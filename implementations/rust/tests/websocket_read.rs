use std::{collections::BTreeMap, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use poem_http_experiment::{
    MAX_BODY_BYTES,
    websocket::{
        self, DEFAULT_DEADLINE, Listener, Peer, ReadInputError, ReadOutcome, SUBPROTOCOL, Unknown,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        handshake::derive_accept_key,
        protocol::{
            Role,
            frame::{
                Frame,
                coding::{Data, OpCode},
            },
        },
    },
};
use uuid::Uuid;

const READ: &str = include_str!("../../../vectors/http/read-request.telex");
const TERMINAL: &str = include_str!("../../../vectors/http/read-response.telex");
const ERROR: &str = include_str!("../../../vectors/http/read-invalid-metadata-error.telex");
const FIXTURE_ID: &str = "574f9552-ccce-4611-a742-5adaed4acb9f";
const SECOND: &str = "75eca596-4268-43eb-8c48-55ca3a12a950";
const MARKER: &str = "ee8b7e71-e35a-46b0-a0af-a6b1a2c4e33d";
const OTHER: &str = "a48f5dbb-6f02-4bb0-8f3c-6f977750a51f";
const CHECK: Duration = Duration::from_secs(3);
type Raw = WebSocketStream<TcpStream>;

#[tokio::test]
async fn both_endpoints_overlap_reads_with_the_same_ids_and_return_out_of_order() {
    let (lookup, mut server_calls) = controlled();
    let mut listener = websocket::listen(lookup).await.unwrap();
    let (lookup, mut client_calls) = controlled();
    let client = Arc::new(
        websocket::connect(listener.local_addr().port(), lookup)
            .await
            .unwrap(),
    );
    let server = Arc::new(accepted(&mut listener).await);

    let left_first = start(&client, "server-slow", FIXTURE_ID);
    let right_first = start(&server, "client-slow", FIXTURE_ID);
    let left_second = start(&client, "server-fast", SECOND);
    let right_second = start(&server, "client-fast", SECOND);
    let mut left = calls(&mut server_calls, 2).await;
    let mut right = calls(&mut client_calls, 2).await;

    finish(&mut left, "server-fast", "fast from server");
    finish(&mut right, "client-fast", "fast from client");
    assert_application(await_read(left_second).await, "$.value", "fast from server");
    assert_application(
        await_read(right_second).await,
        "$.value",
        "fast from client",
    );
    assert!(!left_first.is_finished());
    assert!(!right_first.is_finished());

    finish(&mut left, "server-slow", "slow from server");
    finish(&mut right, "client-slow", "slow from client");
    assert_application(await_read(left_first).await, "$.value", "slow from server");
    assert_application(await_read(right_first).await, "$.value", "slow from client");
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_socket_and_stale_terminals_leave_live_reads_waiting() {
    let mut listener = websocket::listen(|key| async move { Some(key) })
        .await
        .unwrap();
    let mut first = raw(listener.local_addr().port()).await;
    let peer = Arc::new(accepted(&mut listener).await);
    let mut second = raw(listener.local_addr().port()).await;
    let _other = accepted(&mut listener).await;

    let waiting = start(&peer, "welcome", FIXTURE_ID);
    assert_eq!(receive(&mut first).await, binary(READ));
    second.send(binary(TERMINAL)).await.unwrap();
    marker(&mut second, MARKER, "other-marker").await;
    assert!(!waiting.is_finished());

    first
        .send(binary(&TERMINAL.replace(FIXTURE_ID, OTHER)))
        .await
        .unwrap();
    first.send(Message::Text(TERMINAL.into())).await.unwrap();
    first
        .send(binary(
            &TERMINAL.replace("poem.single.v1", "poem.oneway.v1"),
        ))
        .await
        .unwrap();
    marker(&mut first, MARKER, "first-marker").await;
    assert!(!waiting.is_finished());
    first.send(binary(TERMINAL)).await.unwrap();
    assert_application(await_read(waiting).await, "$.value", "café");

    let next = start(&peer, "next", SECOND);
    assert_eq!(receive(&mut first).await, binary(&request(SECOND, "next")));
    first.send(binary(TERMINAL)).await.unwrap();
    marker(&mut first, OTHER, "replay-marker").await;
    assert!(!next.is_finished());
    first
        .send(binary(&ERROR.replace(FIXTURE_ID, SECOND)))
        .await
        .unwrap();
    assert_eq!(
        await_read(next).await,
        ReadOutcome::ProtocolError("poem.message.invalid-metadata".into())
    );
    marker(&mut first, FIXTURE_ID, "no-follow-up").await;
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn fragmented_telex_dispatches_before_a_duplicate_and_reproduces_the_fixture() {
    let (lookup, mut observed) = controlled();
    let listener = websocket::listen(lookup).await.unwrap();
    let mut socket = raw(listener.local_addr().port()).await;

    let (start, end) = READ.as_bytes().split_at(80);
    socket
        .send(Message::Frame(Frame::message(
            start.to_vec(),
            OpCode::Data(Data::Binary),
            false,
        )))
        .await
        .unwrap();
    socket
        .send(Message::Ping(b"fragment reached".as_slice().into()))
        .await
        .unwrap();
    assert_eq!(
        receive(&mut socket).await,
        Message::Pong(b"fragment reached".as_slice().into())
    );
    assert!(observed.try_recv().is_err());

    socket
        .send(Message::Frame(Frame::message(
            end.to_vec(),
            OpCode::Data(Data::Continue),
            true,
        )))
        .await
        .unwrap();
    let (key, reply) = timeout(CHECK, observed.recv()).await.unwrap().unwrap();
    assert_eq!(key, "welcome", "the fragmented message itself dispatches");
    socket.send(binary(READ)).await.unwrap();
    socket
        .send(binary(&request(SECOND, "before")))
        .await
        .unwrap();
    let (key, marker) = timeout(CHECK, observed.recv()).await.unwrap().unwrap();
    assert_eq!(key, "before");
    marker.send(Some("before".into())).unwrap();
    assert_eq!(
        receive(&mut socket).await,
        binary(&terminal(SECOND, "before"))
    );
    reply.send(Some("café".into())).unwrap();
    assert_eq!(receive(&mut socket).await, binary(TERMINAL));

    socket.send(binary(READ)).await.unwrap();
    socket.send(binary(&request(OTHER, "after"))).await.unwrap();
    let (key, marker) = timeout(CHECK, observed.recv()).await.unwrap().unwrap();
    assert_eq!(key, "after");
    marker.send(Some("after".into())).unwrap();
    assert_eq!(
        receive(&mut socket).await,
        binary(&terminal(OTHER, "after"))
    );
    assert!(observed.try_recv().is_err());
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn disconnect_ends_both_waits_and_reconnect_isolates_old_lookup_results() {
    let (lookup, mut server_calls) = controlled();
    let mut listener = websocket::listen(lookup).await.unwrap();
    let (lookup, mut client_calls) = controlled();
    let first = Arc::new(
        websocket::connect(listener.local_addr().port(), lookup)
            .await
            .unwrap(),
    );
    let server = Arc::new(accepted(&mut listener).await);
    let old_left = start(&first, "old-server", FIXTURE_ID);
    let old_right = start(&server, "old-client", FIXTURE_ID);
    let mut left = calls(&mut server_calls, 1).await;
    let mut right = calls(&mut client_calls, 1).await;

    first.close().await;
    timeout(CHECK, server.closed()).await.unwrap();
    assert_eq!(
        await_read(old_left).await,
        ReadOutcome::Unknown(Unknown::Transport)
    );
    assert_eq!(
        await_read(old_right).await,
        ReadOutcome::Unknown(Unknown::Transport)
    );
    let (lookup, mut fresh_client_calls) = controlled();
    let second = Arc::new(
        websocket::connect(listener.local_addr().port(), lookup)
            .await
            .unwrap(),
    );
    let fresh_server = Arc::new(accepted(&mut listener).await);
    let new_left = start(&second, "new-server", FIXTURE_ID);
    let new_right = start(&fresh_server, "new-client", FIXTURE_ID);
    let mut fresh_left = calls(&mut server_calls, 1).await;
    let mut fresh_right = calls(&mut fresh_client_calls, 1).await;

    finish(&mut left, "old-server", "stale server value");
    finish(&mut right, "old-client", "stale client value");
    tokio::task::yield_now().await;
    assert!(!new_left.is_finished());
    assert!(!new_right.is_finished());

    finish(&mut fresh_left, "new-server", "new server value");
    finish(&mut fresh_right, "new-client", "new client value");
    assert_application(await_read(new_left).await, "$.value", "new server value");
    assert_application(await_read(new_right).await, "$.value", "new client value");
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn timeout_discards_late_terminals_and_rejects_live_id_reuse() {
    let mut listener = websocket::listen(|key| async move { Some(key) })
        .await
        .unwrap();
    let mut socket = raw(listener.local_addr().port()).await;
    let peer = Arc::new(accepted(&mut listener).await);
    let id = FIXTURE_ID.parse().unwrap();
    let expired = {
        let peer = peer.clone();
        tokio::spawn(async move {
            peer.read_with_id("expired", Duration::from_millis(50), id)
                .await
                .unwrap()
        })
    };
    assert_eq!(
        receive(&mut socket).await,
        binary(&request(FIXTURE_ID, "expired"))
    );
    assert_eq!(
        await_read(expired).await,
        ReadOutcome::Unknown(Unknown::Timeout)
    );
    assert_eq!(
        peer.read_with_id("reuse", DEFAULT_DEADLINE, id).await,
        Err(ReadInputError::ReusedId)
    );
    let pending = start(&peer, "fresh", SECOND);
    assert_eq!(
        receive(&mut socket).await,
        binary(&request(SECOND, "fresh"))
    );
    socket.send(binary(TERMINAL)).await.unwrap();
    marker(&mut socket, MARKER, "clock-marker").await;
    assert!(!pending.is_finished());
    socket
        .send(binary(&terminal(SECOND, "fresh")))
        .await
        .unwrap();
    assert_application(await_read(pending).await, "$.value", "fresh");
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn complete_terminal_before_transport_eof_settles_the_read() {
    let mut listener = websocket::listen(|_| async { None }).await.unwrap();
    let mut socket = raw(listener.local_addr().port()).await;
    let peer = Arc::new(accepted(&mut listener).await);
    let waiting = start(&peer, "welcome", FIXTURE_ID);
    assert_eq!(receive(&mut socket).await, binary(READ));
    socket.send(binary(TERMINAL)).await.unwrap();
    socket.get_mut().shutdown().await.unwrap();
    assert_application(await_read(waiting).await, "$.value", "café");
    timeout(CHECK, peer.closed()).await.unwrap();
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn outbound_and_listener_lookup_capacity_hold_across_disconnect() {
    let (lookup, mut observed) = controlled();
    let mut listener = websocket::listen(lookup).await.unwrap();
    let port = listener.local_addr().port();
    let client = Arc::new(websocket::connect(port, |_| async { None }).await.unwrap());
    let _server = accepted(&mut listener).await;
    let pending: Vec<_> = (0..16)
        .map(|index| {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .read_key(&format!("held-{index}"), DEFAULT_DEADLINE)
                    .await
                    .unwrap()
            })
        })
        .collect();
    let held = calls(&mut observed, 16).await;
    assert_eq!(
        client.read_key("overflow", DEFAULT_DEADLINE).await.unwrap(),
        ReadOutcome::Unknown(Unknown::Capacity)
    );
    client.close().await;
    for read in pending {
        assert_eq!(
            await_read(read).await,
            ReadOutcome::Unknown(Unknown::Transport)
        );
    }

    let fresh = Arc::new(websocket::connect(port, |_| async { None }).await.unwrap());
    let _fresh_server = accepted(&mut listener).await;
    assert_eq!(
        fresh
            .read_key("blocked", Duration::from_millis(50))
            .await
            .unwrap(),
        ReadOutcome::Unknown(Unknown::Timeout)
    );
    assert!(observed.try_recv().is_err());
    for reply in held.into_values() {
        reply.send(None).unwrap();
    }
    tokio::task::yield_now().await;
    let read = start(&fresh, "released", SECOND);
    let mut ready = calls(&mut observed, 1).await;
    finish(&mut ready, "released", "admitted after release");
    assert_application(await_read(read).await, "$.value", "admitted after release");
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn listener_shutdown_settles_waiting_peers_and_finishes_transport() {
    let (lookup, mut server_calls) = controlled();
    let mut listener = websocket::listen(lookup).await.unwrap();
    let (lookup, mut client_calls) = controlled();
    let client = Arc::new(
        websocket::connect(listener.local_addr().port(), lookup)
            .await
            .unwrap(),
    );
    let server = Arc::new(accepted(&mut listener).await);
    let first = start(&client, "server-held", FIXTURE_ID);
    let second = start(&server, "client-held", FIXTURE_ID);
    let _left = calls(&mut server_calls, 1).await;
    let _right = calls(&mut client_calls, 1).await;

    timeout(CHECK, listener.shutdown()).await.unwrap().unwrap();
    assert!(server.is_closed());
    assert_eq!(
        await_read(first).await,
        ReadOutcome::Unknown(Unknown::Transport)
    );
    assert_eq!(
        await_read(second).await,
        ReadOutcome::Unknown(Unknown::Transport)
    );
}

#[tokio::test]
async fn validates_upgrade_and_message_limits_before_read_dispatch() {
    let (lookup, mut observed) = controlled();
    let mut listener = websocket::listen(lookup).await.unwrap();
    let port = listener.local_addr().port();
    let legacy = handshake(port, "/poem", SUBPROTOCOL, "8").await;
    assert!(legacy.starts_with("HTTP/1.1 426 "));
    assert!(
        legacy
            .to_ascii_lowercase()
            .contains("upgrade: websocket\r\n")
    );
    assert!(
        legacy
            .to_ascii_lowercase()
            .contains("sec-websocket-version: 13\r\n")
    );
    assert!(
        handshake(port, "/poem?query", SUBPROTOCOL, "13")
            .await
            .starts_with("HTTP/1.1 404 ")
    );
    assert!(
        handshake(port, "/poem", "other", "13")
            .await
            .starts_with("HTTP/1.1 400 ")
    );
    let mut socket = raw(port).await;
    let peer = accepted(&mut listener).await;
    socket
        .send(Message::Binary(vec![0; MAX_BODY_BYTES + 1].into()))
        .await
        .unwrap();
    timeout(CHECK, peer.closed()).await.unwrap();
    assert!(observed.try_recv().is_err());
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn listener_accepts_connection_options_across_lists_and_fields() {
    let mut listener = websocket::listen(|_| async { Some("café".into()) })
        .await
        .unwrap();
    let port = listener.local_addr().port();
    for options in [
        "Connection: Upgrade",
        "Connection: keep-alive,\tUpgrade",
        "Connection: keep-alive\r\nConnection: Upgrade",
        "Connection: keep-alive",
    ] {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let request = upgrade_request(port, "/poem", SUBPROTOCOL, "13")
            .replace("Connection: Upgrade", options);
        stream.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut stream).await;
        if options == "Connection: keep-alive" {
            assert!(head.starts_with("HTTP/1.1 400 "), "{head}");
            continue;
        }
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        let peer = accepted(&mut listener).await;
        let mut wire = WebSocketStream::from_raw_socket(stream, Role::Client, None).await;
        wire.send(binary(READ)).await.unwrap();
        assert_eq!(receive(&mut wire).await, binary(TERMINAL));
        drop(wire);
        timeout(CHECK, peer.closed()).await.unwrap();
    }
    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn connector_validates_upgrade_and_preserves_the_switched_stream() {
    for (version, options, match_key, valid) in [
        ("1.1", "Connection: keep-alive,\tUpgrade", true, true),
        (
            "1.1",
            "Connection: keep-alive\r\nConnection: Upgrade",
            true,
            true,
        ),
        ("1.1", "Connection: keep-alive", true, false),
        ("1.1", "Connection: Upgrade", false, false),
        ("1.0", "Connection: Upgrade", true, false),
    ] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_head(&mut stream).await;
            let key = request_key(&head);
            let accept = if match_key {
                derive_accept_key(key.as_bytes())
            } else {
                derive_accept_key(b"different nonce")
            };
            let response = format!(
                "HTTP/{version} 101 Switching Protocols\r\n{options}\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: {SUBPROTOCOL}\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            if valid {
                let mut wire = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
                assert_eq!(receive(&mut wire).await, binary(READ));
                wire.send(binary(TERMINAL)).await.unwrap();
            }
        });
        let peer = websocket::connect(port, |_| async { None }).await;
        if valid {
            let outcome = peer
                .unwrap()
                .read_with_id("welcome", DEFAULT_DEADLINE, FIXTURE_ID.parse().unwrap())
                .await
                .unwrap();
            assert_application(outcome, "$.value", "café");
        } else {
            assert_eq!(peer.err().unwrap().kind(), std::io::ErrorKind::InvalidData);
        }
        timeout(CHECK, remote).await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn connector_bounds_total_input_before_switching_protocols() {
    for (value_len, valid) in [(16, true), (2100, false)] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let remote = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_head(&mut stream).await;
            let accept = derive_accept_key(request_key(&request).as_bytes());
            let value = "a".repeat(value_len);
            let hint = format!("HTTP/1.1 103 Early Hints\r\nX-Test: {value}\r\n\r\n");
            let response = format!(
                "{hint}{hint}HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: {SUBPROTOCOL}\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            if valid {
                let mut wire = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
                assert_eq!(receive(&mut wire).await, binary(READ));
                wire.send(binary(TERMINAL)).await.unwrap();
            }
        });
        let peer = websocket::connect(port, |_| async { None }).await;
        if valid {
            let read = peer
                .unwrap()
                .read_with_id("welcome", DEFAULT_DEADLINE, FIXTURE_ID.parse().unwrap())
                .await
                .unwrap();
            assert_application(read, "$.value", "café");
        } else {
            assert_eq!(peer.err().unwrap().kind(), std::io::ErrorKind::InvalidData);
        }
        timeout(CHECK, remote).await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn application_failures_preserve_the_http_sample_read_contract() {
    let mut listener = websocket::listen(|_| async { None }).await.unwrap();
    let client = websocket::connect(listener.local_addr().port(), |_| async { None })
        .await
        .unwrap();
    let _peer = accepted(&mut listener).await;
    assert_application(
        client.read_key("bad key", DEFAULT_DEADLINE).await.unwrap(),
        "$.error",
        "invalid-read",
    );
    assert_application(
        client.read_key("absent", DEFAULT_DEADLINE).await.unwrap(),
        "$.error",
        "not-found",
    );
    listener.shutdown().await.unwrap();
}

async fn accepted(listener: &mut Listener) -> Peer {
    timeout(CHECK, listener.accept()).await.unwrap().unwrap()
}

fn start(peer: &Arc<Peer>, key: &'static str, id: &str) -> JoinHandle<ReadOutcome> {
    let peer = peer.clone();
    let id = Uuid::parse_str(id).unwrap();
    tokio::spawn(async move { peer.read_with_id(key, DEFAULT_DEADLINE, id).await.unwrap() })
}

async fn await_read(read: JoinHandle<ReadOutcome>) -> ReadOutcome {
    timeout(CHECK, read).await.unwrap().unwrap()
}

type Call = (String, oneshot::Sender<Option<String>>);
type LookupFuture = std::pin::Pin<Box<dyn Future<Output = Option<String>> + Send>>;

fn controlled() -> (
    impl Fn(String) -> LookupFuture,
    mpsc::UnboundedReceiver<Call>,
) {
    let (notify, observed) = mpsc::unbounded_channel();
    (
        move |key| {
            let (send, reply) = oneshot::channel();
            notify.send((key, send)).unwrap();
            Box::pin(async move { reply.await.unwrap_or(None) }) as LookupFuture
        },
        observed,
    )
}

async fn calls(
    observed: &mut mpsc::UnboundedReceiver<Call>,
    count: usize,
) -> BTreeMap<String, oneshot::Sender<Option<String>>> {
    let mut work = BTreeMap::new();
    for _ in 0..count {
        let (key, reply) = timeout(CHECK, observed.recv()).await.unwrap().unwrap();
        assert!(work.insert(key, reply).is_none());
    }
    work
}

fn finish(work: &mut BTreeMap<String, oneshot::Sender<Option<String>>>, key: &str, value: &str) {
    work.remove(key)
        .expect("observed key")
        .send(Some(value.into()))
        .unwrap();
}

async fn raw(port: u16) -> Raw {
    let mut request = format!("ws://127.0.0.1:{port}/poem")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (socket, _) = timeout(CHECK, client_async(request, stream))
        .await
        .unwrap()
        .unwrap();
    socket
}

async fn receive(socket: &mut Raw) -> Message {
    timeout(CHECK, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn marker(socket: &mut Raw, id: &str, key: &str) {
    socket.send(binary(&request(id, key))).await.unwrap();
    assert_eq!(receive(socket).await, binary(&terminal(id, key)));
}

fn binary(text: &str) -> Message {
    Message::Binary(text.as_bytes().to_vec().into())
}

fn request(id: &str, key: &str) -> String {
    READ.replace(FIXTURE_ID, id)
        .replace("value=welcome\n", &format!("value={key}\n"))
}

fn terminal(id: &str, value: &str) -> String {
    TERMINAL
        .replace(FIXTURE_ID, id)
        .replace("value=café\n", &format!("value={value}\n"))
}

fn assert_application(outcome: ReadOutcome, path: &str, value: &str) {
    let ReadOutcome::Application(body) = outcome else {
        panic!("expected application response, got {outcome:?}");
    };
    assert_eq!(body.len(), 1);
    assert_eq!(body[0].get("path"), Some(path));
    assert_eq!(body[0].get("kind"), Some("StringLiteral"));
    assert_eq!(body[0].get("value"), Some(value));
}

async fn handshake(port: u16, path: &str, protocol: &str, version: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let head = upgrade_request(port, path, protocol, version);
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    timeout(CHECK, stream.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn upgrade_request(port: u16, path: &str, protocol: &str, version: &str) -> String {
    format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: {protocol}\r\nSec-WebSocket-Version: {version}\r\n\r\n"
    )
}

async fn read_head(stream: &mut TcpStream) -> String {
    timeout(CHECK, async {
        let mut head = Vec::new();
        while head.len() < 4096 && !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        assert!(head.ends_with(b"\r\n\r\n"));
        String::from_utf8(head).unwrap()
    })
    .await
    .unwrap()
}

fn request_key(head: &str) -> &str {
    head.lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| value.trim())
        })
        .unwrap()
}
