use std::{
    convert::Infallible,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use http_body_util::Empty;
use hyper::{
    HeaderMap, Request, Response, StatusCode, Version,
    body::{Bytes, Incoming},
    header::{
        CONNECTION, HOST, HeaderName, HeaderValue, SEC_WEBSOCKET_EXTENSIONS, SEC_WEBSOCKET_KEY,
        SEC_WEBSOCKET_PROTOCOL, SEC_WEBSOCKET_VERSION, UPGRADE,
    },
    server::conn::http1,
    service::service_fn,
    upgrade::{OnUpgrade, Upgraded},
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::oneshot,
};
use tokio_tungstenite::{
    WebSocketStream, client_async_with_config,
    tungstenite::{
        client::IntoClientRequest,
        handshake::server::create_response_with_body,
        protocol::{Role, WebSocketConfig},
    },
};

use super::{DEFAULT_DEADLINE, HOST_IP, PATH, SUBPROTOCOL};
use crate::MAX_BODY_BYTES;

const MAX_HEAD_BYTES: usize = 4096;
const MAX_WRITE_BYTES: usize = 65_536;
const PROTOCOL_VERSION: &str = "13";
type Reply = Response<Empty<Bytes>>;

fn config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(MAX_HEAD_BYTES)
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_WRITE_BYTES)
        .max_message_size(Some(MAX_BODY_BYTES))
        .max_frame_size(Some(MAX_BODY_BYTES))
}

pub(super) async fn connect(port: u16) -> io::Result<WebSocketStream<ClientStream>> {
    let mut request = format!("ws://{HOST_IP}:{port}{PATH}")
        .into_client_request()
        .map_err(invalid_handshake)?;
    request.headers_mut().insert(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(SUBPROTOCOL),
    );

    let stream = TcpStream::connect((HOST_IP, port)).await?;
    let stream = ClientStream {
        stream,
        remaining: Some(MAX_HEAD_BYTES),
    };
    let (mut socket, response) = client_async_with_config(request, stream, Some(config()))
        .await
        .map_err(invalid_handshake)?;
    if response.version() != Version::HTTP_11
        || !exact_header(response.headers(), SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL)
        || response.headers().contains_key(SEC_WEBSOCKET_EXTENSIONS)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported WebSocket upgrade",
        ));
    }
    socket.get_mut().remaining = None;
    Ok(socket)
}

pub(super) async fn accept(
    stream: TcpStream,
    port: u16,
) -> io::Result<WebSocketStream<TokioIo<Upgraded>>> {
    let host = format!("{HOST_IP}:{port}");
    let (send, receive) = oneshot::channel();
    let send = std::sync::Mutex::new(Some(send));
    http1::Builder::new()
        .keep_alive(false)
        .max_header_size(MAX_HEAD_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(DEFAULT_DEADLINE)
        .serve_connection(
            TokioIo::new(stream),
            service_fn(|mut request| {
                let reply = upgrade_response(&request, &host);
                if reply.status() == StatusCode::SWITCHING_PROTOCOLS
                    && let Some(send) = send.lock().expect("upgrade sender").take()
                {
                    let _ = send.send(hyper::upgrade::on(&mut request));
                }
                std::future::ready(Ok::<_, Infallible>(reply))
            }),
        )
        .with_upgrades()
        .await
        .map_err(invalid_handshake)?;

    let upgrade: OnUpgrade = receive.await.map_err(invalid_handshake)?;
    let upgraded = upgrade.await.map_err(invalid_handshake)?;
    Ok(
        WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(config()))
            .await,
    )
}

fn upgrade_response(request: &Request<Incoming>, host: &str) -> Reply {
    let headers = request.headers();
    if request.uri().scheme().is_some()
        || request.uri().authority().is_some()
        || request
            .uri()
            .path_and_query()
            .is_none_or(|path| path.as_str() != PATH)
    {
        return empty(StatusCode::NOT_FOUND);
    }
    if request.version() != Version::HTTP_11
        || !exact_header(headers, HOST, host)
        || !exact_header(headers, SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL)
        || headers.get_all(SEC_WEBSOCKET_KEY).iter().count() != 1
        || !hyper::body::Body::is_end_stream(request.body())
    {
        return empty(StatusCode::BAD_REQUEST);
    }
    if !exact_header(headers, SEC_WEBSOCKET_VERSION, PROTOCOL_VERSION) {
        let mut reply = empty(StatusCode::UPGRADE_REQUIRED);
        reply
            .headers_mut()
            .insert(UPGRADE, HeaderValue::from_static("websocket"));
        reply
            .headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("Upgrade, close"));
        reply.headers_mut().insert(
            SEC_WEBSOCKET_VERSION,
            HeaderValue::from_static(PROTOCOL_VERSION),
        );
        return reply;
    }
    match create_response_with_body(request, Empty::new) {
        Ok(mut response) => {
            response.headers_mut().insert(
                SEC_WEBSOCKET_PROTOCOL,
                HeaderValue::from_static(SUBPROTOCOL),
            );
            response
        }
        Err(_) => empty(StatusCode::BAD_REQUEST),
    }
}

fn exact_header(headers: &HeaderMap, name: HeaderName, expected: &str) -> bool {
    let mut values = headers.get_all(name).iter();
    values.next().is_some_and(|value| value == expected) && values.next().is_none()
}

fn empty(status: StatusCode) -> Reply {
    let mut response = Response::new(Empty::new());
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("close"));
    response
}

fn invalid_handshake(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

// Tungstenite validates client handshakes and retains any body bytes already read with the 101.
pub(super) struct ClientStream {
    stream: TcpStream,
    remaining: Option<usize>,
}

impl AsyncRead for ClientStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(remaining) = self.remaining else {
            return Pin::new(&mut self.stream).poll_read(cx, out);
        };
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if remaining == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket upgrade headers exceed 4 KiB",
            )));
        }
        let mut capped = ReadBuf::new(out.initialize_unfilled_to(remaining.min(out.remaining())));
        ready!(Pin::new(&mut self.stream).poll_read(cx, &mut capped))?;
        let len = capped.filled().len();
        out.advance(len);
        self.remaining = Some(remaining - len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
