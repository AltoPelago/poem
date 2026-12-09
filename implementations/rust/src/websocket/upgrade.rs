use std::{
    convert::Infallible,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
};

use http_body_util::Empty;
use hyper::{
    HeaderMap, Request, Response, StatusCode, Version,
    body::{Bytes, Incoming},
    client::conn::http1 as http_client,
    header::{
        CONNECTION, HOST, HeaderName, HeaderValue, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_EXTENSIONS,
        SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL, SEC_WEBSOCKET_VERSION, UPGRADE,
    },
    server::conn::http1 as http_server,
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
    WebSocketStream,
    tungstenite::{
        handshake::{client::generate_key, derive_accept_key, server::create_response_with_body},
        protocol::{Role, WebSocketConfig},
    },
};

use super::{DEFAULT_DEADLINE, HOST_IP, PATH, SUBPROTOCOL};
use crate::MAX_BODY_BYTES;

const MAX_HEAD_BYTES: usize = 4096;
const MAX_FRAME_READ: usize = 4096;
const MAX_WIRE_INTERVAL: usize = 2 * MAX_BODY_BYTES;
const MAX_WRITE_BYTES: usize = 65_536;
const PROTOCOL_VERSION: &str = "13";
type Reply = Response<Empty<Bytes>>;
pub(super) type Socket = WebSocketStream<TokioIo<Upgraded>>;

fn config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(MAX_FRAME_READ)
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_WRITE_BYTES)
        .max_message_size(Some(MAX_BODY_BYTES))
        .max_frame_size(Some(MAX_BODY_BYTES))
}

pub(super) async fn connect(port: u16) -> io::Result<(Socket, WireBudget)> {
    let tcp = TcpStream::connect((HOST_IP, port)).await?;
    let (stream, budget) = WireStream::for_upgrade(tcp);
    let (mut sender, connection) = http_client::Builder::new()
        .max_header_size(MAX_HEAD_BYTES)
        .handshake(TokioIo::new(stream))
        .await
        .map_err(invalid_handshake)?;
    let key = generate_key();
    let accept = derive_accept_key(key.as_bytes());
    let request = Request::get(PATH)
        .version(Version::HTTP_11)
        .header(HOST, format!("{HOST_IP}:{port}"))
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header(SEC_WEBSOCKET_VERSION, PROTOCOL_VERSION)
        .header(SEC_WEBSOCKET_KEY, key)
        .header(SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL)
        .body(Empty::<Bytes>::new())
        .map_err(invalid_handshake)?;

    let receive_upgrade = async {
        let mut response = sender
            .send_request(request)
            .await
            .map_err(invalid_handshake)?;
        let headers = response.headers();
        if response.status() != StatusCode::SWITCHING_PROTOCOLS
            || response.version() != Version::HTTP_11
            || !exact_header(headers, SEC_WEBSOCKET_ACCEPT, &accept)
            || !exact_header(headers, SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL)
            || !upgrade_headers(headers)
            || headers.contains_key(SEC_WEBSOCKET_EXTENSIONS)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported WebSocket upgrade",
            ));
        }
        hyper::upgrade::on(&mut response)
            .await
            .map_err(invalid_handshake)
    };
    let (upgraded, ()) = tokio::try_join!(receive_upgrade, async {
        connection.with_upgrades().await.map_err(invalid_handshake)
    })?;
    Ok(open_socket(upgraded, Role::Client, budget).await)
}

pub(super) async fn accept(stream: TcpStream, port: u16) -> io::Result<(Socket, WireBudget)> {
    let host = format!("{HOST_IP}:{port}");
    let (stream, budget) = WireStream::for_upgrade(stream);
    let (send, receive) = oneshot::channel();
    let send = std::sync::Mutex::new(Some(send));
    http_server::Builder::new()
        .keep_alive(false)
        .max_header_size(MAX_HEAD_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(DEFAULT_DEADLINE)
        .serve_connection(
            TokioIo::new(stream),
            service_fn(|mut request| {
                let reply = upgrade_response(&mut request, &host);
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
    Ok(open_socket(upgraded, Role::Server, budget).await)
}

async fn open_socket(upgraded: Upgraded, role: Role, budget: WireBudget) -> (Socket, WireBudget) {
    budget.begin_message_interval();
    (
        WebSocketStream::from_raw_socket(TokioIo::new(upgraded), role, Some(config())).await,
        budget,
    )
}

fn upgrade_response(request: &mut Request<Incoming>, host: &str) -> Reply {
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
        || !upgrade_headers(headers)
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
    // The provider's response helper expects Upgrade in the first Connection field.
    // Hyper has already parsed the original request and the token list was checked above.
    request
        .headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("Upgrade"));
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

fn upgrade_headers(headers: &HeaderMap) -> bool {
    let mut upgrade = headers.get_all(UPGRADE).iter();
    upgrade
        .next()
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
        && upgrade.next().is_none()
        && headers
            .get_all(CONNECTION)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|token| token.trim_ascii().eq_ignore_ascii_case("Upgrade"))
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

/// Counts fresh wire bytes during upgrade and between complete data messages.
#[derive(Clone)]
pub(super) struct WireBudget(Arc<AtomicUsize>);

impl WireBudget {
    pub(super) fn begin_message_interval(&self) {
        self.0.store(MAX_WIRE_INTERVAL, Ordering::Relaxed);
    }
}

struct WireStream<S> {
    inner: S,
    budget: WireBudget,
}

impl<S> WireStream<S> {
    fn for_upgrade(inner: S) -> (Self, WireBudget) {
        let budget = WireBudget(Arc::new(AtomicUsize::new(MAX_HEAD_BYTES)));
        let stream = Self {
            inner,
            budget: budget.clone(),
        };
        (stream, budget)
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for WireStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let remaining = self.budget.0.load(Ordering::Relaxed);
        if remaining == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket wire-byte allowance exhausted",
            )));
        }
        // Bound provider read-ahead as well as the bytes spent before message completion.
        let limit = remaining.min(out.remaining()).min(MAX_FRAME_READ);
        let mut capped = ReadBuf::new(out.initialize_unfilled_to(limit));
        ready!(Pin::new(&mut self.inner).poll_read(cx, &mut capped))?;
        let len = capped.filled().len();
        out.advance(len);
        self.budget.0.fetch_sub(len, Ordering::Relaxed);
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for WireStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    #[tokio::test]
    async fn wire_allowance_stops_input_until_a_complete_message_resets_it() {
        let (mut source, inner) = duplex(64);
        let budget = WireBudget(Arc::new(AtomicUsize::new(5)));
        let mut stream = WireStream {
            inner,
            budget: budget.clone(),
        };
        source.write_all(b"firstsecond").await.unwrap();

        let mut bytes = [0; 32];
        assert_eq!(stream.read(&mut bytes).await.unwrap(), 5);
        assert_eq!(&bytes[..5], b"first");
        assert_eq!(
            stream.read(&mut bytes).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        budget.begin_message_interval();
        assert_eq!(stream.read(&mut bytes).await.unwrap(), 6);
        assert_eq!(&bytes[..6], b"second");
    }
}
