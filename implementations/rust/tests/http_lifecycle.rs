mod support;

use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use hyper::StatusCode;
use poem_http_experiment::{
    Message, Rejection,
    counter::CounterStore,
    decode_message,
    http::{
        DEFAULT_DEADLINE, MEDIA_TYPE, OneWayOutcome, ReadOutcome, Unknown, increment_counter,
        listen_mutation_server, listen_one_way_server, listen_read_server, read_key, send_one_way,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, copy},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, advance, timeout},
};

const READ: &str = include_str!("../../../vectors/http/read-request.telex");
const TERMINAL: &str = include_str!("../../../vectors/http/read-response.telex");
const ERROR: &str = include_str!("../../../vectors/http/read-invalid-metadata-error.telex");
const EXTRA: &str = include_str!("../../../vectors/http/read-extra-metadata.telex");
const INCREMENT: &str = include_str!("../../../vectors/http/increment-request.telex");
const COMMITTED: &str = include_str!("../../../vectors/http/increment-committed-response.telex");
const FIXTURE_ID: &str = "574f9552-ccce-4611-a742-5adaed4acb9f";
const OBSERVATION: Duration = Duration::from_millis(25);

#[tokio::test]
async fn read_initiator_round_trips_and_reports_application_failures() {
    let server = listen_read_server(|key| (key == "welcome").then(|| "café".into()), false)
        .await
        .unwrap();
    let port = server.local_addr().port();
    for (key, path, value) in [
        ("welcome", "$.value", "café"),
        ("unknown", "$.error", "not-found"),
        ("bad key", "$.error", "invalid-read"),
    ] {
        let ReadOutcome::Application(body) = read_key(port, key, DEFAULT_DEADLINE).await.unwrap()
        else {
            panic!("expected application response for {key}");
        };
        assert_eq!(body.len(), 1);
        assert_eq!(body[0].get("path"), Some(path));
        assert_eq!(body[0].get("value"), Some(value));
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn rejects_invalid_http_heads_before_dispatch() {
    let dispatches = Arc::new(AtomicUsize::new(0));
    let observed = dispatches.clone();
    let server = listen_read_server(
        move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Some("café".into())
        },
        true,
    )
    .await
    .unwrap();
    for (line, extra, expected) in [
        (
            "POST /poem HTTP/1.1",
            format!("Content-Type: {MEDIA_TYPE}\r\n"),
            415,
        ),
        (
            "POST /poem HTTP/1.1",
            "Content-Encoding: identity\r\n".into(),
            415,
        ),
        (
            "POST /poem HTTP/1.1",
            format!("X-Padding: {}\r\n", "x".repeat(4096)),
            431,
        ),
        ("GET /poem HTTP/1.1", String::new(), 405),
        ("POST /poem?other HTTP/1.1", String::new(), 404),
        ("POST /poem HTTP/1.0", String::new(), 505),
    ] {
        let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
        stream.write_all(format!("{line}\r\nHost: 127.0.0.1\r\nContent-Type: {MEDIA_TYPE}\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{READ}",READ.len()).as_bytes()).await.unwrap();
        let mut response = Vec::new();
        timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let response = str::from_utf8(&response).unwrap();
        assert_eq!(
            response
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u16>()
                .unwrap(),
            expected,
            "{response}"
        );
        assert!(response.ends_with("\r\n\r\n"));
    }
    assert_eq!(dispatches.load(Ordering::SeqCst), 0);
    let valid = support::post(server.local_addr().port(), READ.as_bytes().to_vec()).await;
    assert_eq!(valid.status, StatusCode::OK);
    assert_eq!(valid.headers[hyper::header::CONTENT_TYPE], MEDIA_TYPE);
    assert_eq!(&valid.body[..], TERMINAL.as_bytes());
    assert_eq!(dispatches.load(Ordering::SeqCst), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn wire_body_limits_apply_before_completion_and_dispatch() {
    let server = listen_read_server(|_| panic!("over-limit input must not dispatch"), true)
        .await
        .unwrap();
    let size = poem_http_experiment::MAX_BODY_BYTES + 1;
    let body = "x".repeat(size);
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    // The held terminal chunk distinguishes streaming rejection from a parse of completed input.
    let wire = format!(
        "POST /poem HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: {MEDIA_TYPE}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{size:x}\r\n{body}\r\n"
    );
    stream.write_all(wire.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with(b"HTTP/1.1 400 "));
    assert!(response.ends_with(b"\r\n\r\n"));
    server.shutdown().await.unwrap();

    let (port, peer) = reply_peer(move |_| wire_200(&body, size, "")).await;
    assert_eq!(
        read_key(port, "welcome", DEFAULT_DEADLINE).await,
        Ok(ReadOutcome::Unknown(Unknown::Rejected(
            Rejection::Representation
        )))
    );
    peer.await.unwrap();
}

#[tokio::test]
async fn accepted_terminal_cannot_settle_a_fresh_exchange() {
    let (listener, port) = test_listener().await;
    let peer = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let first_id = initiation_id(&receive_request(&mut first).await);
        let body = TERMINAL.replace(FIXTURE_ID, &first_id);
        let reply = wire_200(&body, body.len(), "");
        first.write_all(reply.as_bytes()).await.unwrap();
        first.shutdown().await.unwrap();
        let (mut second, _) = listener.accept().await.unwrap();
        assert_ne!(initiation_id(&receive_request(&mut second).await), first_id);
        second.write_all(reply.as_bytes()).await.unwrap();
        second.shutdown().await.unwrap();
    });
    let first = read_key(port, "welcome", DEFAULT_DEADLINE).await.unwrap();
    assert_eq!(
        read_key(port, "welcome", DEFAULT_DEADLINE).await,
        Ok(ReadOutcome::Unknown(Unknown::Rejected(
            Rejection::Correlation
        )))
    );
    let ReadOutcome::Application(body) = first else {
        panic!("first terminal should settle");
    };
    assert_eq!(body[0].get("value"), Some("café"));
    peer.await.unwrap();
}

#[tokio::test]
async fn read_initiator_checks_correlation_representation_framing_and_redirects() {
    for (variant, expected) in [
        ("replay", Unknown::Rejected(Rejection::Correlation)),
        ("duplicate", Unknown::Rejected(Rejection::Representation)),
        ("conflict", Unknown::Rejected(Rejection::Representation)),
        ("incomplete", Unknown::Transport),
        (
            "redirect",
            Unknown::HttpStatus(StatusCode::TEMPORARY_REDIRECT),
        ),
        ("encoding", Unknown::Rejected(Rejection::Representation)),
    ] {
        let (port, peer) = reply_peer(move |request| {
            let id = initiation_id(&request);
            assert_ne!(id, FIXTURE_ID, "each initiating exchange uses its own ID");
            let valid = TERMINAL.replace(FIXTURE_ID, &id);
            match variant {
                "replay" => wire_200(TERMINAL, TERMINAL.len(), ""),
                "duplicate" => { let body = format!("{valid}\n{valid}"); wire_200(&body, body.len(), "") }
                "conflict" => { let body = format!("{valid}\n{}", ERROR.replace(FIXTURE_ID, &id)); wire_200(&body, body.len(), "") }
                "incomplete" => wire_200(&valid, valid.len() + 1, ""),
                "redirect" => "HTTP/1.1 307 Temporary Redirect\r\nLocation: /poem\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
                "encoding" => wire_200(&valid, valid.len(), "Content-Encoding: identity\r\n"),
                _ => unreachable!(),
            }
        }).await;
        assert_eq!(
            read_key(port, "welcome", DEFAULT_DEADLINE).await,
            Ok(ReadOutcome::Unknown(expected)),
            "{variant}"
        );
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn protocol_errors_settle_once_and_an_echo_never_reaches_lookup() {
    for wrong_id in [false, true] {
        let (port, peer) = reply_peer(move |request| {
            let id = if wrong_id {
                FIXTURE_ID.into()
            } else {
                initiation_id(&request)
            };
            let error = ERROR.replace(FIXTURE_ID, &id);
            wire_200(&error, error.len(), "")
        })
        .await;
        let expected = if wrong_id {
            ReadOutcome::Unknown(Unknown::Rejected(Rejection::Correlation))
        } else {
            ReadOutcome::ProtocolError("poem.message.invalid-metadata".into())
        };
        assert_eq!(
            read_key(port, "welcome", DEFAULT_DEADLINE).await,
            Ok(expected)
        );
        peer.await.unwrap();
    }

    let server = listen_read_server(|_| panic!("rejected messages must not run lookup"), true)
        .await
        .unwrap();
    let port = server.local_addr().port();
    let emitted = support::post(port, EXTRA.as_bytes().to_vec()).await;
    assert_eq!(emitted.status, StatusCode::OK);
    assert_eq!(&emitted.body[..], ERROR.as_bytes());
    let echoed = support::post(port, emitted.body.to_vec()).await;
    assert_eq!(echoed.status, StatusCode::BAD_REQUEST);
    assert!(echoed.body.is_empty());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn client_timeout_and_malformed_handoff_never_report_success() {
    let (listener, port) = test_listener().await;
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(initiation_id(&receive_request(&mut stream).await).len(), 36);
        let mut second = [0];
        assert_eq!(
            timeout(Duration::from_secs(3), stream.read(&mut second))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(
            timeout(OBSERVATION, listener.accept()).await.is_err(),
            "client retried"
        );
    });
    assert_eq!(
        read_key(port, "welcome", Duration::from_millis(250)).await,
        Ok(ReadOutcome::Unknown(Unknown::Timeout))
    );
    peer.await.unwrap();

    for (wire, expected) in [
        (
            "HTTP/1.1 204 No Content\r\nConnection: close\r\nContent-Type: text/plain\r\n\r\n",
            Unknown::Rejected(Rejection::Representation),
        ),
        (
            "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\nextra bytes",
            Unknown::Transport,
        ),
    ] {
        let (port, peer) = reply_peer(move |_| wire.into()).await;
        assert_eq!(
            send_one_way(port, "café", DEFAULT_DEADLINE).await,
            Ok(OneWayOutcome::Unknown(expected))
        );
        peer.await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn client_settles_complete_terminals_only_before_the_deadline() {
    with_manual_clock(async {
        let tick = Duration::from_millis(1);
        for elapsed in [
            DEFAULT_DEADLINE - tick,
            DEFAULT_DEADLINE,
            DEFAULT_DEADLINE + tick,
        ] {
            let (listener, port) = test_listener().await;
            let started = Instant::now();
            let client = tokio::spawn(read_key(port, "welcome", DEFAULT_DEADLINE));
            let (mut peer, _) = listener.accept().await.unwrap();
            let id = initiation_id(&receive_request(&mut peer).await);
            let terminal = TERMINAL.replace(FIXTURE_ID, &id);
            let (prefix, last) = terminal.split_at(terminal.len() - 1);
            peer.write_all(wire_200(prefix, terminal.len(), "").as_bytes())
                .await
                .unwrap();
            assert!(!client.is_finished(), "one terminal byte is still missing");

            advance(elapsed).await;
            assert_eq!(Instant::now() - started, elapsed);
            let write = peer.write_all(last.as_bytes()).await;
            let result = client.await.unwrap().unwrap();
            if elapsed < DEFAULT_DEADLINE {
                write.unwrap();
                let ReadOutcome::Application(body) = result else {
                    panic!("expected application terminal before the cutoff, got {result:?}");
                };
                assert_eq!(body[0].get("value"), Some("café"));
            } else {
                assert_eq!(result, ReadOutcome::Unknown(Unknown::Timeout));
            }
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn listener_dispatches_or_discloses_only_before_the_deadline() {
    with_manual_clock(async {
        let lookups = Arc::new(AtomicUsize::new(0));
        let observed = lookups.clone();
        let server = listen_read_server(
            move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Some("café".into())
            },
            true,
        )
        .await
        .unwrap();
        let tick = Duration::from_millis(1);
        for (body, expected) in [(READ, TERMINAL), (EXTRA, ERROR)] {
            let baseline = lookups.load(Ordering::SeqCst);
            for elapsed in [DEFAULT_DEADLINE - tick, DEFAULT_DEADLINE, DEFAULT_DEADLINE + tick] {
                let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
                let started = Instant::now();
                // The interim reply confirms the body is being read with the admission clock running.
                let head = format!(
                    "POST /poem HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: {MEDIA_TYPE}\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                let mut interim = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
                stream.read_exact(&mut interim).await.unwrap();
                assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
                let (prefix, last) = body.split_at(body.len() - 1);
                stream.write_all(prefix.as_bytes()).await.unwrap();

                advance(elapsed).await;
                assert_eq!(Instant::now() - started, elapsed);
                let write = stream.write_all(last.as_bytes()).await;
                let mut reply = Vec::new();
                let read = stream.read_to_end(&mut reply).await;
                if elapsed < DEFAULT_DEADLINE {
                    write.unwrap();
                    read.unwrap();
                    assert!(reply.starts_with(b"HTTP/1.1 200 "));
                    assert!(reply.ends_with(expected.as_bytes()));
                } else {
                    if let Err(error) = read {
                        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                    }
                    if !reply.is_empty() {
                        assert!(reply.starts_with(b"HTTP/1.1 408 "));
                        assert!(reply.ends_with(b"\r\n\r\n"));
                    }
                }
                assert_eq!(lookups.load(Ordering::SeqCst), baseline + usize::from(body == READ));
            }
        }
        server.shutdown().await.unwrap();
    })
    .await;
}

async fn with_manual_clock(test: impl Future<Output = ()>) {
    // A live blocking task suppresses auto-advance while loopback I/O is pending.
    // Its wall-time limit also bounds the test while Tokio time is paused.
    let (finish, finished) = std::sync::mpsc::channel::<()>();
    let mut watchdog =
        tokio::task::spawn_blocking(move || finished.recv_timeout(Duration::from_secs(5)));
    tokio::select! {
        _ = test => {
            drop(finish);
            watchdog.await.unwrap().unwrap_err();
        }
        _ = &mut watchdog => panic!("controlled-clock loopback test did not finish"),
    }
}

#[tokio::test]
async fn lost_response_after_commit_preserves_one_durable_increment() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("counter.db");
    let store = CounterStore::open(&path).unwrap();
    let observer = CounterStore::open(&path).unwrap();
    assert_eq!(observer.read().unwrap(), 0);
    let server = listen_mutation_server(store, false).await.unwrap();
    let (port, proxy) = lose_reply(server.local_addr().port(), move |reply| {
        assert!(reply.starts_with(b"HTTP/1.1 200 "));
        assert!(reply.ends_with(b"path=$.revision\nkind=NumberLiteral\nvalue=1\n"));
        assert_eq!(observer.read().unwrap(), 1);
    })
    .await;
    assert_eq!(
        increment_counter(port, DEFAULT_DEADLINE).await,
        Ok(ReadOutcome::Unknown(Unknown::Transport))
    );
    proxy.await.unwrap();
    server.shutdown().await.unwrap();
    let reopened = CounterStore::open(&path).unwrap();
    assert_eq!(reopened.read().unwrap(), 1);
    let server = listen_mutation_server(reopened, false).await.unwrap();
    let ReadOutcome::Application(body) =
        read_key(server.local_addr().port(), "counter", DEFAULT_DEADLINE)
            .await
            .unwrap()
    else {
        panic!("expected counter lookup");
    };
    assert_eq!(body[0].get("value"), Some("1"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn incomplete_and_timed_out_uploads_leave_the_counter_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("counter.db");
    let server = listen_mutation_server(CounterStore::open(&path).unwrap(), false)
        .await
        .unwrap();
    let port = server.local_addr().port();
    let incomplete = format!(
        "POST /poem HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: {MEDIA_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{INCREMENT}",
        INCREMENT.len() + 1
    );
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    stream.write_all(incomplete.as_bytes()).await.unwrap();
    stream.shutdown().await.unwrap();
    let mut rejected = Vec::new();
    timeout(Duration::from_secs(5), stream.read_to_end(&mut rejected))
        .await
        .unwrap()
        .unwrap();
    assert!(!rejected.starts_with(b"HTTP/1.1 200 "));

    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    stream.write_all(incomplete.as_bytes()).await.unwrap();
    let mut expired = Vec::new();
    timeout(Duration::from_secs(5), stream.read_to_end(&mut expired))
        .await
        .unwrap()
        .unwrap();
    assert!(
        expired.starts_with(b"HTTP/1.1 408 "),
        "{}",
        String::from_utf8_lossy(&expired)
    );
    assert_eq!(CounterStore::open(&path).unwrap().read().unwrap(), 0);

    let complete = support::post(port, INCREMENT.as_bytes().to_vec()).await;
    assert_eq!(complete.status, StatusCode::OK);
    assert_eq!(&complete.body[..], COMMITTED.as_bytes());
    server.shutdown().await.unwrap();
    assert_eq!(CounterStore::open(&path).unwrap().read().unwrap(), 1);
}

#[tokio::test]
async fn a_failed_commit_rolls_back_before_the_next_request() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("counter.db");
    let server = listen_mutation_server(CounterStore::open(&path).unwrap(), false)
        .await
        .unwrap();
    let reader = rusqlite::Connection::open(&path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let read = || {
        reader
            .query_row(
                "SELECT revision FROM poem_counter WHERE id = 1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!(read(), 0);
    let port = server.local_addr().port();
    assert_eq!(
        increment_counter(port, DEFAULT_DEADLINE).await,
        Ok(ReadOutcome::Unknown(Unknown::HttpStatus(
            StatusCode::INTERNAL_SERVER_ERROR
        )))
    );
    reader.execute_batch("COMMIT").unwrap();
    assert_eq!(read(), 0);
    let application = increment_counter(port, DEFAULT_DEADLINE).await.unwrap();
    let ReadOutcome::Application(body) = application else {
        panic!("valid transaction should recover");
    };
    assert_eq!(body[1].get("value"), Some("1"));
    assert_eq!(read(), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn lost_handoff_still_consumes_one_job_and_active_work_counts_toward_capacity() {
    let (jobs, mut received) = mpsc::unbounded_channel();
    let (release, released) = oneshot::channel();
    let released = std::sync::Mutex::new(Some(released));
    let listener = listen_one_way_server(
        move |message| {
            let release = released.lock().unwrap().take();
            let _ = jobs.send(message);
            async move {
                if let Some(release) = release {
                    let _ = release.await;
                }
            }
        },
        1,
        true,
    )
    .await
    .unwrap();
    let target = listener.server.local_addr().port();
    let (front, proxy) = lose_reply(target, |reply| {
        assert!(reply.starts_with(b"HTTP/1.1 204 "));
        assert!(reply.ends_with(b"\r\n\r\n"));
    })
    .await;
    assert_eq!(
        send_one_way(front, "café", DEFAULT_DEADLINE).await,
        Ok(OneWayOutcome::Unknown(Unknown::Transport))
    );
    proxy.await.unwrap();
    let full = Ok(OneWayOutcome::Unknown(Unknown::HttpStatus(
        StatusCode::SERVICE_UNAVAILABLE,
    )));
    assert_eq!(
        send_one_way(target, "queue full", DEFAULT_DEADLINE).await,
        full
    );
    assert!(received.try_recv().is_err());
    listener.resume();
    assert_eq!(
        timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("café")
    );
    assert_eq!(
        send_one_way(target, "still active", DEFAULT_DEADLINE).await,
        full
    );
    listener.server.shutdown().await.unwrap();
    release.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn shutdown_discards_waiting_jobs_even_with_an_active_worker() {
    let (jobs, mut delivered) = mpsc::unbounded_channel();
    let (release, released) = oneshot::channel();
    let released = std::sync::Mutex::new(Some(released));
    let listener = listen_one_way_server(
        move |job| {
            let release = released.lock().unwrap().take();
            let _ = jobs.send(job);
            async move {
                if let Some(release) = release {
                    let _ = release.await;
                }
            }
        },
        2,
        false,
    )
    .await
    .unwrap();
    let port = listener.server.local_addr().port();
    for job in ["active", "waiting"] {
        assert_eq!(
            send_one_way(port, job, DEFAULT_DEADLINE).await,
            Ok(OneWayOutcome::HandedOff)
        );
    }
    assert_eq!(
        timeout(Duration::from_secs(2), delivered.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("active")
    );
    listener.server.shutdown().await.unwrap();
    release.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), delivered.recv())
            .await
            .unwrap(),
        None
    );
}

async fn test_listener() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

async fn reply_peer(
    reply: impl FnOnce(Vec<u8>) -> String + Send + 'static,
) -> (u16, JoinHandle<()>) {
    let (listener, port) = test_listener().await;
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let response = reply(receive_request(&mut stream).await);
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
        assert!(
            timeout(OBSERVATION, listener.accept()).await.is_err(),
            "follow-up request"
        );
    });
    (port, peer)
}

async fn receive_request(stream: &mut TcpStream) -> Vec<u8> {
    timeout(Duration::from_secs(3), async {
        let mut request = Vec::new();
        let mut chunk = [0; 1024];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0 && request.len() + read <= 20_480);
            request.extend_from_slice(&chunk[..read]);
            if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                let head = str::from_utf8(&request[..end]).unwrap();
                let size = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find_map(|(key, value)| {
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .expect("client declares its body length");
                if let Some(body) = request.get(end + 4..end + 4 + size) {
                    return body.to_vec();
                }
            }
        }
    })
    .await
    .expect("bounded peer request")
}

fn initiation_id(bytes: &[u8]) -> String {
    let Message::SingleInitiation { interaction_id, .. } = decode_message(bytes).unwrap() else {
        panic!("expected single initiation");
    };
    interaction_id
}

fn wire_200(body: &str, length: usize, extra_headers: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {MEDIA_TYPE}\r\nContent-Length: {length}\r\n{extra_headers}Connection: close\r\n\r\n{body}"
    )
}

async fn lose_reply(
    target: u16,
    check: impl FnOnce(&[u8]) + Send + 'static,
) -> (u16, JoinHandle<()>) {
    let (front, port) = test_listener().await;
    let proxy = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async {
            let (mut inbound, _) = front.accept().await.unwrap();
            let mut upstream = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, target)).await.unwrap();
            let (mut from_client, _) = inbound.split();
            let (mut from_server, mut to_server) = upstream.split();
            let mut reply = Vec::new();
            tokio::select! {
                read = from_server.read_to_end(&mut reply) => { read.unwrap(); },
                _ = copy(&mut from_client, &mut to_server) => panic!("initiator closed before commit or admission"),
            }
            check(&reply);
            drop(inbound);
            drop(upstream);
            assert!(timeout(OBSERVATION, front.accept()).await.is_err(), "initiator retried after loss");
        }).await.expect("bounded loss proxy");
    });
    (port, proxy)
}
