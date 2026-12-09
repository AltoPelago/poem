//! Bidirectional single-response reads over trusted IPv4 WebSocket connections.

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

pub use crate::http::DEFAULT_DEADLINE;
pub use session::{Peer, ReadInputError, ReadOutcome, Unknown};

const HOST_IP: Ipv4Addr = Ipv4Addr::LOCALHOST;
const PATH: &str = "/poem";
const MAX_SESSIONS: usize = 16;
const MAX_LOOKUPS: usize = 16;
pub const SUBPROTOCOL: &str = "poem.telex.v1";

pub struct Listener {
    address: SocketAddr,
    accepted: mpsc::Receiver<Peer>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<io::Result<()>>>,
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

    /// Stop admission, settle waiting reads, and drain the owned transports.
    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop.send_replace(true);
        self.task
            .take()
            .expect("listener task")
            .await
            .map_err(io::Error::other)?
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

/// Open a fresh socket and correlation scope. Either endpoint can serve local reads.
pub async fn connect<F, Fut>(port: u16, lookup: F) -> io::Result<Peer>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<String>> + Send + 'static,
{
    let (socket, wire_budget) = timeout(DEFAULT_DEADLINE, upgrade::connect(port)).await??;
    let (peer, session) = session::Session::new(
        session::lookup(lookup),
        Arc::new(Semaphore::new(MAX_LOOKUPS)),
    );
    tokio::spawn(session.run(socket, wire_budget, None));
    Ok(peer)
}

pub async fn listen<F, Fut>(lookup: F) -> io::Result<Listener>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<String>> + Send + 'static,
{
    let listener = TcpListener::bind((HOST_IP, 0)).await?;
    let address = listener.local_addr()?;
    let (send_peer, accepted) = mpsc::channel(MAX_SESSIONS);
    let (stop, stopping) = watch::channel(false);
    let task = tokio::spawn(serve(
        listener,
        address.port(),
        session::lookup(lookup),
        send_peer,
        stopping,
    ));
    Ok(Listener {
        address,
        accepted,
        stop,
        task: Some(task),
    })
}

async fn serve(
    listener: TcpListener,
    port: u16,
    lookup: Arc<session::Lookup>,
    accepted: mpsc::Sender<Peer>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(MAX_SESSIONS));
    let budget = Arc::new(Semaphore::new(MAX_LOOKUPS));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = session::stopping(&mut stop) => break,
            _ = connections.join_next(), if !connections.is_empty() => {},
            result = listener.accept() => {
                let (stream, _) = result?;
                let Ok(slot) = slots.clone().try_acquire_owned() else { continue; };
                let mut stopping = stop.clone();
                let (lookup, budget, accepted) = (lookup.clone(), budget.clone(), accepted.clone());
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
                    let (peer, session) = session::Session::new(lookup, budget);
                    if accepted.try_send(peer).is_ok() {
                        session.run(socket, wire_budget, Some(stopping)).await;
                    }
                });
            }
        }
    }
    drop(listener);
    drop(accepted);
    while connections.join_next().await.is_some() {}
    Ok(())
}
