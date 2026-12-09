use std::{net::Ipv4Addr, time::Duration};

use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Request, StatusCode, Version, body::Bytes, client::conn::http1, header};
use hyper_util::rt::TokioIo;
use poem_http_experiment::http::MEDIA_TYPE;
use tokio::{net::TcpStream, time::timeout};

pub struct TestReply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

pub async fn post(port: u16, bytes: Vec<u8>) -> TestReply {
    timeout(Duration::from_secs(5), async {
        let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .expect("connect test HTTP peer");
        let (mut send, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .expect("prepare test connection");
        let request = Request::post("/poem")
            .version(Version::HTTP_11)
            .header(header::HOST, format!("127.0.0.1:{port}"))
            .header(header::CONNECTION, "close")
            .header(header::CONTENT_TYPE, MEDIA_TYPE)
            .header(header::CONTENT_LENGTH, bytes.len())
            .body(Full::new(Bytes::from(bytes)))
            .expect("test request");
        let (reply, connection) = tokio::join!(
            async move {
                let response = send.send_request(request).await.expect("receive headers");
                let (head, body) = response.into_parts();
                assert_eq!(head.version, Version::HTTP_11);
                TestReply {
                    status: head.status,
                    headers: head.headers,
                    body: body.collect().await.expect("complete HTTP body").to_bytes(),
                }
            },
            connection.without_shutdown()
        );
        assert!(
            connection
                .expect("complete test exchange")
                .read_buf
                .is_empty()
        );
        reply
    })
    .await
    .expect("bounded test exchange")
}
