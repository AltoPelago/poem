use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use aes_telex::TelexRecord;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode, Version,
    body::{Bytes, Incoming},
    header::{ALLOW, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    task::{JoinHandle, JoinSet},
    time::{Instant, timeout_at},
};

use super::{
    DEFAULT_DEADLINE, HOST, MAX_HEADER_BYTES, MEDIA_TYPE, PATH, expired, has_representation,
    read_body,
};
use crate::{
    Message, Policy, Rejection, body_record, counter::CounterStore, decode_for_policy,
    encode_message, queue::Queue,
};

const CONNECTIONS: u32 = 16;
const INVALID_METADATA: &str = "poem.message.invalid-metadata";
type Reply = Response<Full<Bytes>>;
type Lookup = dyn Fn(&str) -> Option<String> + Send + Sync;

enum Service {
    Read(Box<Lookup>, bool),
    Mutation(Mutex<CounterStore>, bool),
    OneWay(Arc<Queue>),
}

pub struct Server {
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<io::Result<()>>>,
    queue: Option<Arc<Queue>>,
}

impl Server {
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop();
        self.task
            .take()
            .expect("listener task")
            .await
            .map_err(io::Error::other)?
    }

    fn stop(&mut self) {
        if let Some(queue) = &self.queue {
            queue.close();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

pub struct OneWayServer {
    pub server: Server,
    queue: Arc<Queue>,
}

impl OneWayServer {
    pub fn pause(&self) {
        self.queue.pause(true);
    }
    pub fn resume(&self) {
        self.queue.pause(false);
    }
}

pub async fn listen_read_server(
    lookup: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    disclose_protocol_errors: bool,
) -> io::Result<Server> {
    listen(Service::Read(Box::new(lookup), disclose_protocol_errors)).await
}

pub async fn listen_mutation_server(
    store: CounterStore,
    disclose_protocol_errors: bool,
) -> io::Result<Server> {
    listen(Service::Mutation(
        Mutex::new(store),
        disclose_protocol_errors,
    ))
    .await
}

pub async fn listen_one_way_server<F, Fut>(
    consume: F,
    capacity: usize,
    start_paused: bool,
) -> io::Result<OneWayServer>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    if !(1..=64).contains(&capacity) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "one-way capacity must be 1–64",
        ));
    }
    let queue = Arc::new(Queue::new(capacity, start_paused));
    let server = listen(Service::OneWay(queue.clone())).await?;
    queue.clone().run(consume);
    Ok(OneWayServer { server, queue })
}

async fn listen(service: Service) -> io::Result<Server> {
    let listener = TcpListener::bind((HOST, 0)).await?;
    let address = listener.local_addr()?;
    let queue = match &service {
        Service::OneWay(queue) => Some(queue.clone()),
        _ => None,
    };
    let (stop, receiver) = oneshot::channel();
    let task = tokio::spawn(serve(listener, Arc::new(service), receiver));
    Ok(Server {
        address,
        stop: Some(stop),
        task: Some(task),
        queue,
    })
}

async fn serve(
    listener: TcpListener,
    service: Arc<Service>,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(CONNECTIONS as usize));
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = &mut stop => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(error) };
                let Ok(slot) = slots.clone().try_acquire_owned() else { continue; };
                let (slot, service) = (Arc::new(slot), service.clone());
                connections.spawn(async move {
                    let _ = http1::Builder::new().keep_alive(false).max_header_size(MAX_HEADER_BYTES)
                        .timer(TokioTimer::new()).header_read_timeout(DEFAULT_DEADLINE)
                        .serve_connection(TokioIo::new(stream), service_fn(move |request| {
                            let (service, slot) = (service.clone(), slot.clone());
                            async move { Ok::<_, Infallible>(handle(request, service, slot).await) }
                        })).await;
                });
            }
        }
    };
    drop(listener);
    if let Service::OneWay(queue) = service.as_ref() {
        queue.close();
    }
    while connections.join_next().await.is_some() {}
    // A disconnected client can leave an already admitted storage task running.
    let _drained = slots.acquire_many(CONNECTIONS).await;
    result
}

async fn handle(
    request: Request<Incoming>,
    service: Arc<Service>,
    slot: Arc<OwnedSemaphorePermit>,
) -> Reply {
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    if request.version() != Version::HTTP_11 {
        return reject(StatusCode::HTTP_VERSION_NOT_SUPPORTED);
    }
    let uri = request.uri();
    if uri.scheme().is_some()
        || uri.authority().is_some()
        || uri
            .path_and_query()
            .is_none_or(|path| path.as_str() != PATH)
    {
        return reject(StatusCode::NOT_FOUND);
    }
    if request.method() != Method::POST {
        let mut reply = reject(StatusCode::METHOD_NOT_ALLOWED);
        reply
            .headers_mut()
            .insert(ALLOW, HeaderValue::from_static("POST"));
        return reply;
    }
    if !has_representation(request.headers()) {
        return reject(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let body = match timeout_at(deadline, read_body(request.into_body())).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return reject(StatusCode::BAD_REQUEST),
        Err(_) => return reject(StatusCode::REQUEST_TIMEOUT),
    };
    let policy = match service.as_ref() {
        Service::OneWay(_) => Policy::OneWay,
        _ => Policy::Single,
    };
    let message = decode_for_policy(&body, Some(policy));
    if expired(deadline) {
        return reject(StatusCode::REQUEST_TIMEOUT);
    }
    match (service.as_ref(), message) {
        (Service::OneWay(queue), Ok(Message::OneWayInitiation { body, .. })) => {
            match value(&body, "$.message") {
                Some(message) if queue.admit(message.into()) => reject(StatusCode::NO_CONTENT),
                Some(_) => reject(StatusCode::SERVICE_UNAVAILABLE),
                None => reject(StatusCode::BAD_REQUEST),
            }
        }
        (
            Service::Read(_, true) | Service::Mutation(_, true),
            Err(Rejection::ExtraInitiationMetadata { interaction_id }),
        ) => terminal(Message::ProtocolError {
            interaction_id,
            error_id: INVALID_METADATA.into(),
        }),
        (
            Service::Read(..) | Service::Mutation(..),
            Ok(Message::SingleInitiation {
                interaction_id,
                body,
            }),
        ) => {
            // The dispatch owns its admission slot until application work settles.
            match tokio::task::spawn_blocking(move || {
                let _slot = slot;
                match service.as_ref() {
                    Service::Read(lookup, _) => Some(vec![read_value(&body, |key| lookup(key))]),
                    Service::Mutation(store, _) => mutate(&body, &mut *store.lock().ok()?),
                    Service::OneWay(_) => unreachable!("single-response dispatch"),
                }
            })
            .await
            {
                Ok(Some(body)) => terminal(Message::ApplicationResponse {
                    interaction_id,
                    body,
                }),
                _ => reject(StatusCode::INTERNAL_SERVER_ERROR),
            }
        }
        _ => reject(StatusCode::BAD_REQUEST),
    }
}

fn value<'a>(body: &'a [TelexRecord], path: &str) -> Option<&'a str> {
    let [record] = body else {
        return None;
    };
    if record.get("path") != Some(path) || record.get("kind") != Some("StringLiteral") {
        return None;
    }
    record.get("value")
}

fn read_value(body: &[TelexRecord], lookup: impl FnOnce(&str) -> Option<String>) -> TelexRecord {
    let Some(key) = value(body, "$.key").filter(|key| {
        key.len() <= 64
            && key.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    }) else {
        return body_record("$.error", "StringLiteral", "invalid-read".into());
    };
    match lookup(key) {
        Some(found) => body_record("$.value", "StringLiteral", found),
        None => body_record("$.error", "StringLiteral", "not-found".into()),
    }
}

fn mutate(body: &[TelexRecord], store: &mut CounterStore) -> Option<Vec<TelexRecord>> {
    if body.first().and_then(|record| record.get("path")) == Some("$.key") {
        let mut read_failed = false;
        let response = read_value(body, |key| {
            if key != "counter" {
                return None;
            }
            match store.read() {
                Ok(revision) => Some(revision.to_string()),
                Err(_) => {
                    read_failed = true;
                    None
                }
            }
        });
        return (!read_failed).then_some(vec![response]);
    }
    if value(body, "$.operation") != Some("increment") {
        return Some(vec![body_record(
            "$.error",
            "StringLiteral",
            "invalid-mutation".into(),
        )]);
    }
    let revision = store.increment().ok()?;
    Some(vec![
        body_record("$.status", "StringLiteral", "committed".into()),
        body_record("$.revision", "NumberLiteral", revision.to_string()),
    ])
}

fn reject(status: StatusCode) -> Reply {
    reply(status, Bytes::new())
}

fn terminal(message: Message) -> Reply {
    match encode_message(message) {
        Ok(encoded) => {
            let mut result = reply(StatusCode::OK, Bytes::from(encoded));
            result
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static(MEDIA_TYPE));
            result
        }
        Err(_) => reject(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

fn reply(status: StatusCode, bytes: Bytes) -> Reply {
    let mut reply = Response::new(Full::new(bytes));
    *reply.status_mut() = status;
    reply
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    reply
        .headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("close"));
    reply
}
