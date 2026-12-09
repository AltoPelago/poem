use std::{
    collections::HashMap,
    env,
    error::Error,
    io::{self, BufRead, Read},
    sync::{Arc, Mutex},
    time::Duration,
};

use poem_http_experiment::{
    counter::CounterStore,
    websocket::{self, HandoffOutcome, Listener, Peer, ReadInputError, ReadOutcome, Unknown},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Lookups = Arc<Mutex<HashMap<String, oneshot::Sender<Option<String>>>>>;
const MAX_LINE: u64 = 1024;
const MAX_PEERS: usize = 16;

#[derive(Deserialize)]
#[serde(tag = "command", rename_all = "kebab-case", deny_unknown_fields)]
enum Command {
    Read {
        peer: u32,
        tag: u32,
        key: String,
        id: String,
    },
    Increment {
        peer: u32,
        tag: u32,
        id: String,
    },
    Handoff {
        peer: u32,
        tag: u32,
        id: String,
        message: String,
    },
    Resume,
    Release {
        key: String,
        value: Option<String>,
    },
    Close {
        peer: u32,
    },
    Reconnect,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let lookups = Lookups::default();
    let lookup = {
        let lookups = lookups.clone();
        move |key| {
            let lookups = lookups.clone();
            async move { controlled(lookups, key, "lookup").await }
        }
    };
    let mut peers = HashMap::new();
    let mut tasks = JoinSet::new();
    let mut next = 1;
    let mut input = read_commands();
    let mut queue = None;
    let (mut listener, connect_port) = match env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [mode] if mode == "listen" => {
            let listener = websocket::listen(lookup.clone()).await?;
            ready(&listener);
            (Some(listener), None)
        }
        [mode, path] if mode == "counter" => {
            let listener = websocket::listen_mutation(CounterStore::open(path)?).await?;
            ready(&listener);
            (Some(listener), None)
        }
        [mode, capacity] if mode == "one-way" => {
            let jobs = lookups.clone();
            let server = websocket::listen_one_way(
                move |message| {
                    let jobs = jobs.clone();
                    async move {
                        let _ = controlled(jobs, message, "job").await;
                    }
                },
                capacity.parse()?,
                true,
            )
            .await?;
            ready(&server.listener);
            queue = Some(server);
            (None, None)
        }
        [mode, port] if mode == "connect" => {
            let port = port.parse()?;
            attach(
                &mut peers,
                &mut tasks,
                &mut next,
                websocket::connect(port, lookup.clone()).await?,
            )?;
            (None, Some(port))
        }
        _ => {
            return Err(invalid(
                "expected listen, counter <path>, one-way <capacity>, or connect <port>",
            )
            .into());
        }
    };
    loop {
        tokio::select! {
            command = input.recv() => {
                let Some(command) = command else { break; };
                match command? {
                    Command::Read { peer, tag, key, id } => {
                        let peer = find_peer(&peers, peer)?.clone();
                        let id = Uuid::parse_str(&id)?;
                        tasks.spawn(async move {
                            outcome(tag, peer.read_with_id(&key, Duration::from_secs(5), id).await.map(terminal));
                        });
                    }
                    Command::Increment { peer, tag, id } => {
                        let peer = find_peer(&peers, peer)?.clone();
                        let id = Uuid::parse_str(&id)?;
                        tasks.spawn(async move {
                            outcome(tag, peer.increment_counter_with_id(Duration::from_secs(5), id).await.map(terminal));
                        });
                    }
                    Command::Handoff { peer, tag, id, message } => {
                        let peer = find_peer(&peers, peer)?.clone();
                        let id = Uuid::parse_str(&id)?;
                        tasks.spawn(async move {
                            outcome(tag, peer.send_one_way_with_id(&message, Duration::from_secs(5), id).await.map(handoff));
                        });
                    }
                    Command::Resume => queue.as_ref().ok_or_else(|| invalid("no one-way queue"))?.resume(),
                    Command::Release { key, value } => {
                        let responder = lookups.lock().unwrap().remove(&key).ok_or_else(|| invalid("unknown lookup"))?;
                        responder.send(value).map_err(|_| invalid("lookup receiver dropped"))?;
                    }
                    Command::Close { peer } => {
                        let peer = find_peer(&peers, peer)?.clone();
                        tasks.spawn(async move { peer.close().await });
                    }
                    Command::Reconnect => {
                        let port = connect_port.ok_or_else(|| invalid("reconnect requires a connector"))?;
                        if peers.values().any(|peer| !peer.is_closed()) {
                            return Err(invalid("close the previous peer before reconnecting").into());
                        }
                        let peer = websocket::connect(port, lookup.clone()).await?;
                        attach(&mut peers, &mut tasks, &mut next, peer)?;
                    }
                }
            }
            peer = accept(&mut listener) => {
                attach(&mut peers, &mut tasks, &mut next, peer.ok_or_else(|| invalid("listener stopped"))?)?;
            }
            Some(join) = tasks.join_next() => join?,
        }
    }
    if let Some(queue) = queue {
        queue.listener.shutdown().await?;
    } else if let Some(listener) = listener {
        listener.shutdown().await?;
    } else {
        for peer in peers.values() {
            peer.close().await;
        }
    }
    while let Some(join) = tasks.join_next().await {
        join?;
    }
    Ok(())
}

async fn accept(listener: &mut Option<Listener>) -> Option<Peer> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

fn attach(
    peers: &mut HashMap<u32, Arc<Peer>>,
    tasks: &mut JoinSet<()>,
    next: &mut u32,
    peer: Peer,
) -> io::Result<()> {
    peers.retain(|_, peer| !peer.is_closed());
    if peers.len() >= MAX_PEERS {
        return Err(invalid("too many live peers"));
    }
    let id = *next;
    *next = next
        .checked_add(1)
        .ok_or_else(|| invalid("peer ID exhausted"))?;
    let peer = Arc::new(peer);
    peers.insert(id, peer.clone());
    emit(json!({"event": "peer", "peer": id}));
    tasks.spawn(async move {
        peer.closed().await;
        emit(json!({"event": "closed", "peer": id}));
    });
    Ok(())
}

fn find_peer(peers: &HashMap<u32, Arc<Peer>>, peer: u32) -> io::Result<&Arc<Peer>> {
    peers.get(&peer).ok_or_else(|| invalid("unknown peer"))
}

async fn controlled(lookups: Lookups, key: String, event: &str) -> Option<String> {
    let (send, receive) = oneshot::channel();
    {
        let mut waiting = lookups.lock().unwrap();
        assert!(
            !waiting.contains_key(&key),
            "unexpected duplicate lookup for {key}"
        );
        waiting.insert(key.clone(), send);
    }
    emit(json!({"event": event, "key": key}));
    let value = receive.await.ok().flatten();
    emit(json!({"event": "released", "key": key}));
    value
}

fn read_commands() -> mpsc::Receiver<io::Result<Command>> {
    let (send, receive) = mpsc::channel(8);
    std::thread::spawn(move || {
        let mut input = io::stdin().lock();
        loop {
            let mut line = String::new();
            let command = match (&mut input).take(MAX_LINE + 1).read_line(&mut line) {
                Ok(0) => break,
                Ok(size) if size as u64 <= MAX_LINE && line.ends_with('\n') => {
                    serde_json::from_str(&line).map_err(io::Error::other)
                }
                Ok(_) => Err(invalid("incomplete or oversized command")),
                Err(error) => Err(error),
            };
            let failed = command.is_err();
            if send.blocking_send(command).is_err() || failed {
                break;
            }
        }
    });
    receive
}

fn ready(listener: &Listener) {
    emit(json!({"event": "ready", "port": listener.local_addr().port()}));
}

fn outcome(tag: u32, result: std::result::Result<Value, ReadInputError>) {
    match result {
        Ok(outcome) => emit(json!({"event": "outcome", "tag": tag, "outcome": outcome})),
        Err(error) => {
            emit(json!({"event": "input-error", "tag": tag, "error": format!("{error:?}")}))
        }
    }
}

fn terminal(outcome: ReadOutcome) -> Value {
    match outcome {
        ReadOutcome::Application(body) => {
            let records: Vec<Map<String, Value>> = body
                .into_iter()
                .map(|record| {
                    record
                        .fields()
                        .iter()
                        .map(|(name, value)| (name.clone(), Value::String(value.clone())))
                        .collect()
                })
                .collect();
            json!({"kind": "application", "body": records})
        }
        ReadOutcome::ProtocolError(error_id) => {
            json!({"kind": "protocol-error", "errorId": error_id})
        }
        ReadOutcome::Unknown(reason) => unknown(reason),
    }
}

fn handoff(result: HandoffOutcome) -> Value {
    match result {
        HandoffOutcome::HandedOff => json!({"kind": "handed-off"}),
        HandoffOutcome::QueueFull => json!({"kind": "rejected", "reason": "full"}),
        HandoffOutcome::Unknown(reason) => unknown(reason),
    }
}

fn unknown(reason: Unknown) -> Value {
    let reason = match reason {
        Unknown::Capacity => "capacity",
        Unknown::Timeout => "timeout",
        Unknown::Transport => "transport",
    };
    json!({"kind": "unknown", "reason": reason})
}

fn emit(event: Value) {
    println!("{event}");
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
