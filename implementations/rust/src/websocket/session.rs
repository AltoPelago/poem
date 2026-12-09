use std::{
    collections::{HashMap, HashSet},
    future::{Future, pending},
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use aes_telex::TelexRecord;
use futures_util::{SinkExt, StreamExt, stream::FuturesUnordered};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::{JoinError, JoinHandle},
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Error as CarrierError, Message as Frame},
};
use uuid::Uuid;

use crate::{
    Message, Policy, Rejection, body_record,
    counter::CounterStore,
    counter_service::serve_counter,
    decode_for_policy, encode_message,
    queue::{Admission, Queue},
    read_service::{invalid_read, read_key, read_result, value},
};

use super::upgrade::WireBudget;

const MAX_PENDING: usize = 16;
const MAX_HISTORY: usize = 256;
// Three queued payloads plus the frame being written fit within four Telex body limits.
const MAX_QUEUED: usize = 3;
const HANDOFF_PREFIX: &str = "poem.handoff.v1 ";
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type Lookup = dyn Fn(String) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> + Send + Sync;

#[derive(Clone)]
pub(super) enum Service {
    Read(Arc<Lookup>),
    Counter(Arc<Mutex<CounterStore>>),
    OneWay(Arc<Queue>),
}

impl Service {
    pub(super) fn read<F, Fut>(f: F) -> Self
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<String>> + Send + 'static,
    {
        Self::Read(Arc::new(move |key| Box::pin(f(key))))
    }

    pub(super) fn counter(store: CounterStore) -> Self {
        Self::Counter(Arc::new(Mutex::new(store)))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReadInputError {
    InvalidDeadline,
    Representation(Rejection),
    ReusedId,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReadOutcome {
    Application(Vec<TelexRecord>),
    ProtocolError(String),
    Unknown(Unknown),
}

#[derive(Debug, PartialEq, Eq)]
pub enum HandoffOutcome {
    HandedOff,
    QueueFull,
    Unknown(Unknown),
}

enum Outcome {
    Application(Vec<TelexRecord>),
    ProtocolError(String),
    Handoff(HandoffOutcome),
    Unknown(Unknown),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Unknown {
    Capacity,
    Timeout,
    Transport,
}

pub struct Peer {
    commands: mpsc::Sender<Initiation>,
    stop: watch::Sender<bool>,
    closed: watch::Receiver<()>,
}

impl Peer {
    pub async fn read_key(
        &self,
        key: &str,
        duration: Duration,
    ) -> Result<ReadOutcome, ReadInputError> {
        self.read_with_id(key, duration, Uuid::new_v4()).await
    }

    /// Supply a UUIDv4 explicitly when exercising correlation with fixed IDs.
    pub async fn read_with_id(
        &self,
        key: &str,
        duration: Duration,
        id: Uuid,
    ) -> Result<ReadOutcome, ReadInputError> {
        self.send_single("$.key", key, duration, id).await
    }

    pub async fn increment_counter(
        &self,
        duration: Duration,
    ) -> Result<ReadOutcome, ReadInputError> {
        self.increment_counter_with_id(duration, Uuid::new_v4())
            .await
    }

    /// Supply a UUIDv4 explicitly when exercising mutation correlation with fixed IDs.
    pub async fn increment_counter_with_id(
        &self,
        duration: Duration,
        id: Uuid,
    ) -> Result<ReadOutcome, ReadInputError> {
        self.send_single("$.operation", "increment", duration, id)
            .await
    }

    /// Send once and wait for the WebSocket binding acknowledgement of queue admission.
    pub async fn send_one_way(
        &self,
        message: &str,
        duration: Duration,
    ) -> Result<HandoffOutcome, ReadInputError> {
        self.send_one_way_with_id(message, duration, Uuid::new_v4())
            .await
    }

    pub async fn send_one_way_with_id(
        &self,
        message: &str,
        duration: Duration,
        id: Uuid,
    ) -> Result<HandoffOutcome, ReadInputError> {
        match self
            .send(Policy::OneWay, "$.message", message, duration, id)
            .await?
        {
            Outcome::Handoff(outcome) => Ok(outcome),
            Outcome::Unknown(reason) => Ok(HandoffOutcome::Unknown(reason)),
            _ => unreachable!("one-way initiation accepts only its binding acknowledgement"),
        }
    }

    async fn send_single(
        &self,
        path: &str,
        value: &str,
        duration: Duration,
        id: Uuid,
    ) -> Result<ReadOutcome, ReadInputError> {
        match self.send(Policy::Single, path, value, duration, id).await? {
            Outcome::Application(body) => Ok(ReadOutcome::Application(body)),
            Outcome::ProtocolError(error) => Ok(ReadOutcome::ProtocolError(error)),
            Outcome::Unknown(reason) => Ok(ReadOutcome::Unknown(reason)),
            Outcome::Handoff(_) => {
                unreachable!("single-response initiation accepts only a POEM terminal")
            }
        }
    }

    async fn send(
        &self,
        policy: Policy,
        path: &str,
        value: &str,
        duration: Duration,
        id: Uuid,
    ) -> Result<Outcome, ReadInputError> {
        if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&duration) {
            return Err(ReadInputError::InvalidDeadline);
        }
        if self.is_closed() || *self.stop.borrow() {
            return Ok(Outcome::Unknown(Unknown::Transport));
        }
        let reserved = match self.commands.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Ok(Outcome::Unknown(Unknown::Capacity));
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Ok(Outcome::Unknown(Unknown::Transport));
            }
        };
        if value.len() > 4090 {
            return Err(ReadInputError::Representation(Rejection::Representation));
        }
        let id = id.to_string();
        let body = vec![body_record(path, "StringLiteral", value.into())];
        let initiation = match policy {
            Policy::Single => Message::SingleInitiation {
                interaction_id: id.clone(),
                body,
            },
            Policy::OneWay => Message::OneWayInitiation {
                interaction_id: Some(id.clone()),
                body,
            },
        };
        let message = encode_message(initiation).map_err(ReadInputError::Representation)?;
        let (reply, outcome) = oneshot::channel();
        reserved.send(Initiation {
            id,
            frame: binary(message),
            waiting: Pending {
                policy,
                deadline: Instant::now() + duration,
                reply,
            },
        });
        outcome
            .await
            .unwrap_or(Ok(Outcome::Unknown(Unknown::Transport)))
    }

    /// End this peer's interactions and wait for the bounded transport close.
    pub async fn close(&self) {
        self.stop.send_replace(true);
        self.closed().await;
    }

    pub fn is_closed(&self) -> bool {
        self.closed.has_changed().is_err()
    }

    pub async fn closed(&self) {
        let _ = self.closed.clone().changed().await;
    }
}

struct Initiation {
    id: String,
    frame: Frame,
    waiting: Pending,
}

struct Pending {
    policy: Policy,
    deadline: Instant,
    reply: oneshot::Sender<Result<Outcome, ReadInputError>>,
}

impl Pending {
    fn settle(self, result: Outcome) {
        let result = if Instant::now() >= self.deadline {
            Outcome::Unknown(Unknown::Timeout)
        } else {
            result
        };
        let _ = self.reply.send(Ok(result));
    }
}

type CompletedWork = (String, Option<Vec<TelexRecord>>, OwnedSemaphorePermit);

pub(super) struct Session {
    service: Service,
    budget: Arc<Semaphore>,
    issued: HashSet<String>,
    received: HashSet<String>,
    pending: HashMap<String, Pending>,
    work: FuturesUnordered<JoinHandle<CompletedWork>>,
    commands: mpsc::Receiver<Initiation>,
    stop: watch::Receiver<bool>,
    closed: watch::Sender<()>,
}

enum Event {
    Command(Option<Initiation>),
    Frame(Option<Result<Frame, CarrierError>>),
    Work(Result<CompletedWork, JoinError>),
    Expired,
}

#[derive(Clone, Copy)]
enum End {
    LocalClose,
    RemoteClose,
    Transport,
}

impl Session {
    pub(super) fn new(service: Service, budget: Arc<Semaphore>) -> (Peer, Self) {
        let (send, commands) = mpsc::channel(MAX_PENDING);
        let (stop, stopping) = watch::channel(false);
        let (closed, notice) = watch::channel(());
        (
            Peer {
                commands: send,
                stop,
                closed: notice,
            },
            Self {
                service,
                budget,
                issued: HashSet::new(),
                received: HashSet::new(),
                pending: HashMap::new(),
                work: FuturesUnordered::new(),
                commands,
                stop: stopping,
                closed,
            },
        )
    }

    pub(super) async fn run<S>(
        mut self,
        socket: WebSocketStream<S>,
        wire_budget: WireBudget,
        mut listener: Option<watch::Receiver<bool>>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let local_stop = self.stop.clone();
        let listener_stop = listener.clone();
        let (mut send, mut receive) = socket.split();
        let (queue, mut outgoing) = mpsc::channel(MAX_QUEUED);
        let end = {
            let writer = async {
                while let Some(frame) = outgoing.recv().await {
                    if send.send(frame).await.is_err() {
                        break;
                    }
                }
            };
            tokio::pin!(writer);
            loop {
                let next_deadline = self.pending.values().map(|read| read.deadline).min();
                let event = tokio::select! {
                    biased;
                    _ = stopping(&mut self.stop) => break End::LocalClose,
                    _ = listener_stopping(&mut listener) => break End::LocalClose,
                    _ = &mut writer => break End::Transport,
                    event = async {
                        tokio::select! {
                            read = self.commands.recv() => Event::Command(read),
                            frame = receive.next() => {
                                if matches!(frame, Some(Ok(Frame::Binary(_) | Frame::Text(_)))) {
                                    wire_budget.begin_message_interval();
                                }
                                Event::Frame(frame)
                            },
                            Some(done) = self.work.next() => Event::Work(done),
                            _ = wake_at(next_deadline) => Event::Expired,
                        }
                    } => event,
                };
                // Serialize synchronous settlement and admission with either close signal.
                let local_stop = local_stop.borrow();
                let listener_stop = listener_stop.as_ref().map(watch::Receiver::borrow);
                if *local_stop || listener_stop.as_deref() == Some(&true) {
                    break End::LocalClose;
                }
                if let Some(end) = self.handle(event, &queue) {
                    break end;
                }
            }
        };

        // Drop waiters before the close exchange. Admitted application work can still finish on
        // this connection's detached tasks, retaining the listener's work permits.
        let Self {
            closed,
            pending,
            commands,
            work,
            ..
        } = self;
        drop((pending, commands, work));
        let _closed = closed;
        drop(queue);
        drop(outgoing);
        match end {
            End::LocalClose => {
                let _ = timeout(CLOSE_TIMEOUT, async {
                    send.close().await?;
                    while let Some(Ok(frame)) = receive.next().await {
                        if frame.is_close() {
                            break;
                        }
                    }
                    Ok::<_, CarrierError>(())
                })
                .await;
            }
            End::RemoteClose => {
                // Tungstenite queued the close reply on receipt of the peer's Close.
                let _ = timeout(CLOSE_TIMEOUT, send.flush()).await;
            }
            End::Transport => {}
        }
    }

    fn handle(&mut self, event: Event, queue: &mpsc::Sender<Frame>) -> Option<End> {
        match event {
            Event::Command(Some(initiation)) => self.start_send(initiation, queue),
            Event::Command(None) => Some(End::LocalClose),
            Event::Frame(Some(Ok(Frame::Close(_)))) => Some(End::RemoteClose),
            Event::Frame(Some(Ok(Frame::Binary(bytes)))) => self.receive(&bytes, queue),
            Event::Frame(Some(Ok(Frame::Text(ack)))) => {
                self.receive_ack(ack.as_str());
                None
            }
            Event::Frame(Some(Ok(_))) => None,
            Event::Frame(_) | Event::Work(Err(_) | Ok((_, None, _))) => Some(End::Transport),
            Event::Work(Ok((id, Some(body), _permit))) => respond(queue, id, body),
            Event::Expired => {
                let now = Instant::now();
                for (_, request) in self
                    .pending
                    .extract_if(|_, request| request.deadline <= now)
                {
                    request.settle(Outcome::Unknown(Unknown::Timeout));
                }
                None
            }
        }
    }

    fn start_send(&mut self, initiation: Initiation, queue: &mpsc::Sender<Frame>) -> Option<End> {
        let Initiation { id, frame, waiting } = initiation;
        if waiting.reply.is_closed() {
            return None;
        }
        if Instant::now() >= waiting.deadline {
            waiting.settle(Outcome::Unknown(Unknown::Timeout));
        } else if self.pending.len() >= MAX_PENDING || self.issued.len() >= MAX_HISTORY {
            waiting.settle(Outcome::Unknown(Unknown::Capacity));
        } else if !self.issued.insert(id.clone()) {
            let _ = waiting.reply.send(Err(ReadInputError::ReusedId));
        } else {
            self.pending.insert(id, waiting);
            if queue.try_send(frame).is_err() {
                return Some(End::Transport);
            }
        }
        None
    }

    fn receive(&mut self, bytes: &[u8], queue: &mpsc::Sender<Frame>) -> Option<End> {
        match decode_for_policy(bytes, None) {
            Ok(Message::ApplicationResponse {
                interaction_id,
                body,
            }) => {
                self.settle(&interaction_id, Policy::Single, Outcome::Application(body));
                None
            }
            Ok(Message::ProtocolError {
                interaction_id,
                error_id,
            }) => {
                self.settle(
                    &interaction_id,
                    Policy::Single,
                    Outcome::ProtocolError(error_id),
                );
                None
            }
            Ok(Message::SingleInitiation {
                interaction_id,
                body,
            }) if !matches!(&self.service, Service::OneWay(_)) => {
                self.start_work(interaction_id, body, queue)
            }
            Ok(Message::OneWayInitiation {
                interaction_id: Some(id),
                body,
            }) => self.accept_one_way(id, &body, queue),
            _ => None,
        }
    }

    fn receive_ack(&mut self, text: &str) {
        let Some(remainder) = text.strip_prefix(HANDOFF_PREFIX) else {
            return;
        };
        let Some((id, status)) = remainder.split_at_checked(36) else {
            return;
        };
        let outcome = match status {
            " accepted" => HandoffOutcome::HandedOff,
            " full" => HandoffOutcome::QueueFull,
            _ => return,
        };
        self.settle(id, Policy::OneWay, Outcome::Handoff(outcome));
    }

    fn settle(&mut self, id: &str, policy: Policy, outcome: Outcome) {
        if self
            .pending
            .get(id)
            .is_some_and(|waiting| waiting.policy == policy)
            && let Some(waiting) = self.pending.remove(id)
        {
            waiting.settle(outcome);
        }
    }

    fn accept_one_way(
        &mut self,
        id: String,
        body: &[TelexRecord],
        outgoing: &mpsc::Sender<Frame>,
    ) -> Option<End> {
        let Service::OneWay(queue) = &self.service else {
            return None;
        };
        let message = value(body, "$.message")?;
        let queue = queue.clone();
        if !self.admit_id(&id)? {
            return Some(End::LocalClose);
        }
        let status = match queue.admission(message.into()) {
            Admission::Accepted => "accepted",
            Admission::Full => "full",
            Admission::Closed => return Some(End::LocalClose),
        };
        outgoing
            .try_send(Frame::Text(format!("{HANDOFF_PREFIX}{id} {status}").into()))
            .err()
            .map(|_| End::Transport)
    }

    /// None denotes a replay; Some(false) denotes exhausted connection history.
    fn admit_id(&mut self, id: &str) -> Option<bool> {
        if self.received.contains(id) {
            return None;
        }
        if self.received.len() >= MAX_HISTORY {
            return Some(false);
        }
        self.received.insert(id.into());
        Some(true)
    }

    fn start_work(
        &mut self,
        id: String,
        body: Vec<TelexRecord>,
        queue: &mpsc::Sender<Frame>,
    ) -> Option<End> {
        if !self.admit_id(&id)? {
            return Some(End::LocalClose);
        }

        let Ok(permit) = self.budget.clone().try_acquire_owned() else {
            return None;
        };
        match &self.service {
            Service::Read(lookup) => {
                let Some(key) = read_key(&body) else {
                    return respond(queue, id, vec![invalid_read()]);
                };
                let (lookup, key) = (lookup.clone(), key.to_owned());
                self.work.push(tokio::spawn(async move {
                    let body = vec![read_result(lookup(key).await)];
                    (id, Some(body), permit)
                }));
            }
            Service::Counter(store) => {
                let store = store.clone();
                self.work.push(tokio::task::spawn_blocking(move || {
                    let result = store
                        .lock()
                        .ok()
                        .and_then(|mut store| serve_counter(&body, &mut store));
                    (id, result, permit)
                }));
            }
            Service::OneWay(_) => unreachable!("single-response service"),
        }
        None
    }
}

fn binary(message: String) -> Frame {
    Frame::Binary(message.into_bytes().into())
}

fn respond(queue: &mpsc::Sender<Frame>, id: String, body: Vec<TelexRecord>) -> Option<End> {
    let response = encode_message(Message::ApplicationResponse {
        interaction_id: id,
        body,
    });
    let Ok(message) = response else {
        return Some(End::Transport);
    };
    queue
        .try_send(binary(message))
        .err()
        .map(|_| End::Transport)
}

pub(super) async fn stopping(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|&closed| closed).await;
}

async fn listener_stopping(listener: &mut Option<watch::Receiver<bool>>) {
    match listener {
        Some(stop) => stopping(stop).await,
        None => pending().await,
    }
}

async fn wake_at(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}
