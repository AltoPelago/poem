//! Bidirectional single-response interactions over trusted IPv4 WebSocket connections.

mod session;
mod upgrade;

use std::{
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

use crate::{counter::CounterStore, queue::Queue};

pub use crate::http::DEFAULT_DEADLINE;
pub use session::{HandoffOutcome, Peer, ReadInputError, ReadOutcome, Unknown};

const HOST_IP: Ipv4Addr = Ipv4Addr::LOCALHOST;
const PATH: &str = "/poem";
const MAX_SESSIONS: usize = 16;
const MAX_WORK: usize = 16;
pub use crate::envelope::WEBSOCKET_SUBPROTOCOL_V1 as SUBPROTOCOL;

pub struct Listener {
    address: SocketAddr,
    accepted: mpsc::Receiver<Peer>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<io::Result<()>>>,
    queue: Option<Arc<Queue>>,
}

impl Listener {
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Receive an upgraded peer with its own correlation state.
    pub async fn accept(&mut self) -> Option<Peer> {
        while let Some(peer) = self.accepted.recv().await {
            if !peer.is_closed() {
                return Some(peer);
            }
        }
        None
    }

    /// Stop admission and drain the transports and any admitted counter work.
    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop();
        self.task
            .take()
            .expect("listener task")
            .await
            .map_err(io::Error::other)?
    }

    fn stop(&self) {
        self.stop.send_replace(true);
        if let Some(queue) = &self.queue {
            queue.close();
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop();
    }
}

pub struct OneWayListener {
    pub listener: Listener,
    queue: Arc<Queue>,
}

impl OneWayListener {
    pub fn pause(&self) {
        self.queue.pause(true);
    }

    pub fn resume(&self) {
        self.queue.pause(false);
    }
}

pub async fn listen_one_way<F, Fut>(
    consume: F,
    capacity: usize,
    start_paused: bool,
) -> io::Result<OneWayListener>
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
    let listener = listen_service(session::Service::OneWay(queue.clone())).await?;
    queue.clone().run(consume);
    Ok(OneWayListener { listener, queue })
}

/// Open a fresh socket and correlation scope. Either endpoint can serve local reads.
pub async fn connect<F, Fut>(port: u16, lookup: F) -> io::Result<Peer>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<String>> + Send + 'static,
{
    let (socket, wire_budget) = timeout(DEFAULT_DEADLINE, upgrade::connect(port)).await??;
    let (peer, session) = session::Session::new(
        session::Service::read(lookup),
        Arc::new(Semaphore::new(MAX_WORK)),
    );
    tokio::spawn(session.run(socket, wire_budget, None));
    Ok(peer)
}

pub async fn listen<F, Fut>(lookup: F) -> io::Result<Listener>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<String>> + Send + 'static,
{
    listen_service(session::Service::read(lookup)).await
}

/// Take ownership of the file-backed store and serve reads and increments.
pub async fn listen_mutation(store: CounterStore) -> io::Result<Listener> {
    listen_service(session::Service::counter(store)).await
}

async fn listen_service(service: session::Service) -> io::Result<Listener> {
    let listener = TcpListener::bind((HOST_IP, 0)).await?;
    let address = listener.local_addr()?;
    let (send_peer, accepted) = mpsc::channel(MAX_SESSIONS);
    let (stop, stopping) = watch::channel(false);
    let queue = match &service {
        session::Service::OneWay(queue) => Some(queue.clone()),
        _ => None,
    };
    let task = tokio::spawn(serve(
        listener,
        address.port(),
        service,
        send_peer,
        stopping,
    ));
    Ok(Listener {
        address,
        accepted,
        stop,
        task: Some(task),
        queue,
    })
}

async fn serve(
    listener: TcpListener,
    port: u16,
    service: session::Service,
    accepted: mpsc::Sender<Peer>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(MAX_SESSIONS));
    let budget = Arc::new(Semaphore::new(MAX_WORK));
    let counter_service = matches!(&service, session::Service::Counter(_));
    let passive = !matches!(&service, session::Service::Read(_));
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = session::stopping(&mut stop) => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => {},
            result = listener.accept() => {
                let (stream, _) = match result {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        connections.abort_all();
                        break Err(error);
                    }
                };
                let Ok(slot) = slots.clone().try_acquire_owned() else { continue; };
                let mut stopping = stop.clone();
                let (service, budget, accepted) = (service.clone(), budget.clone(), accepted.clone());
                connections.spawn(async move {
                    let _slot = slot;
                    let (socket, wire_budget) = tokio::select! {
                        biased;
                        _ = session::stopping(&mut stopping) => return,
                        result = timeout(DEFAULT_DEADLINE, upgrade::accept(stream, port)) => {
                            let Ok(Ok(socket)) = result else { return; };
                            socket
                        }
                    };
                    let (peer, session) = session::Session::new(service, budget);
                    let held_peer = match accepted.try_send(peer) {
                        Ok(()) => None,
                        // A passive listener can answer without a caller polling accept.
                        Err(error) if passive => Some(error.into_inner()),
                        Err(_) => return,
                    };
                    session.run(socket, wire_budget, Some(stopping)).await;
                    drop(held_peer);
                });
            }
        }
    };
    if let session::Service::OneWay(queue) = &service {
        queue.close();
    }
    drop(listener);
    drop(accepted);
    while connections.join_next().await.is_some() {}
    if counter_service {
        let _drained = budget
            .acquire_many(MAX_WORK as u32)
            .await
            .map_err(io::Error::other)?;
    }
    result
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use futures_util::{SinkExt, StreamExt};
    use tokio::{net::TcpStream, sync::oneshot};
    use tokio_tungstenite::{
        client_async,
        tungstenite::{Message, client::IntoClientRequest},
    };

    use super::*;

    #[tokio::test]
    async fn counter_serves_after_notification_queue_fills_without_accept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("counter.sqlite");
        let listener = listen_mutation(CounterStore::open(&path).unwrap())
            .await
            .unwrap();

        for expected in 1..=MAX_SESSIONS + 1 {
            let peer = connect(listener.local_addr().port(), |_| async { None })
                .await
                .unwrap();
            let outcome = peer.increment_counter(DEFAULT_DEADLINE).await.unwrap();
            let ReadOutcome::Application(body) = outcome else {
                panic!("session {expected} should receive a committed revision, got {outcome:?}");
            };
            assert_eq!(body[0].get("value"), Some("committed"));
            let expected = expected.to_string();
            assert_eq!(body[1].get("value"), Some(expected.as_str()));
            peer.close().await;
        }

        listener.shutdown().await.unwrap();
        assert_eq!(
            CounterStore::open(path).unwrap().read().unwrap(),
            (MAX_SESSIONS + 1) as i64
        );
    }

    #[tokio::test]
    async fn shutdown_drains_admitted_counter_work_after_socket_loss() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("counter.sqlite");
        let store = Arc::new(Mutex::new(CounterStore::open(&path).unwrap()));
        let mut listener = listen_service(session::Service::Counter(store.clone()))
            .await
            .unwrap();
        let port = listener.local_addr().port();
        let (locked, holding) = oneshot::channel();
        let (release, hold) = oneshot::channel::<()>();
        let lock = tokio::task::spawn_blocking(move || {
            let _guard = store.lock().unwrap();
            locked.send(()).unwrap();
            let _ = hold.blocking_recv();
        });
        holding.await.unwrap();

        let mut request = format!("ws://{HOST_IP}:{port}{PATH}")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
        let stream = TcpStream::connect((HOST_IP, port)).await.unwrap();
        let (mut wire, _) = timeout(DEFAULT_DEADLINE, client_async(request, stream))
            .await
            .unwrap()
            .unwrap();
        let peer = timeout(DEFAULT_DEADLINE, listener.accept())
            .await
            .unwrap()
            .unwrap();
        wire.send(Message::Binary(
            include_bytes!("../../../../vectors/http/increment-request.telex")
                .as_slice()
                .into(),
        ))
        .await
        .unwrap();
        // A Pong after the increment shows the session reached the next frame.
        wire.send(Message::Ping(Vec::new().into())).await.unwrap();
        assert!(
            timeout(DEFAULT_DEADLINE, wire.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .is_pong()
        );
        drop(wire);
        timeout(DEFAULT_DEADLINE, peer.closed()).await.unwrap();

        let mut shutdown = tokio::spawn(listener.shutdown());
        assert!(
            timeout(Duration::from_millis(40), &mut shutdown)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        lock.await.unwrap();
        timeout(DEFAULT_DEADLINE, shutdown)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(CounterStore::open(path).unwrap().read().unwrap(), 1);
    }
}
