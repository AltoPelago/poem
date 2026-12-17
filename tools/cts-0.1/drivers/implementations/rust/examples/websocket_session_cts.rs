use poem_http_experiment::websocket::{self as ws, HandoffOutcome, ReadInputError, ReadOutcome, Peer, Unknown};
use serde_json::{Map, Value, json};
use std::{collections::BTreeMap, future::ready, io::{self, Write}, sync::{Arc, Mutex}, time::Duration};
use tokio::{sync::{Notify, oneshot}, task::JoinHandle};
use uuid::Uuid;

fn unknown(value: Unknown) -> Value {
    json!({"kind":"unknown", "reason":format!("{value:?}").to_lowercase()})
}

async fn operate(peer: Arc<Peer>, service: String, id: Uuid, timeout: Duration) -> Value {
    let result = if service == "read" {
        peer.read_with_id("welcome", timeout, id).await.map(|result| match result {
            ReadOutcome::Application(body) => {
                let records: Vec<_> = body.into_iter().map(|record| json!({
                    "path":record.get("path").unwrap(), "kind":record.get("kind").unwrap(), "value":record.get("value").unwrap(),
                })).collect();
                json!({"kind":"application","body":records})
            }
            ReadOutcome::ProtocolError(id) => json!({"kind":"protocol-error","errorId":id}),
            ReadOutcome::Unknown(value) => unknown(value),
        })
    } else {
        peer.send_one_way_with_id("café", timeout, id).await.map(|result| match result {
            HandoffOutcome::HandedOff => json!({"kind":"handed-off"}),
            HandoffOutcome::QueueFull => json!({"kind":"rejected","reason":"full"}),
            HandoffOutcome::Unknown(value) => unknown(value),
        })
    };
    match result {
        Ok(value) => value,
        Err(ReadInputError::ReusedId) => json!({"kind":"refused","reason":"reused-id"}),
        Err(other) => panic!("unexpected client error {other:?}"),
    }
}

fn read() -> Option<Value> {
    let mut line = String::new();
    (io::stdin().read_line(&mut line).unwrap() != 0).then(|| serde_json::from_str(&line).unwrap())
}

#[derive(Default)]
struct Worker {
    jobs: Vec<String>,
    gates: Vec<Option<oneshot::Sender<()>>>,
}

async fn collect(calls: &mut BTreeMap<String, JoinHandle<Value>>, outcomes: &mut Map<String, Value>) {
    let finished: Vec<String> = calls.iter().filter(|(_, task)| task.is_finished())
        .map(|(name, _)| name.clone()).collect();
    for name in finished {
        let value = calls.remove(&name).unwrap().await.unwrap();
        outcomes.insert(name, value);
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let worker = Arc::new(Mutex::new(Worker::default()));
    let jobs_ready = Arc::new(Notify::new());
    let mut peers: BTreeMap<String, Arc<Peer>> = BTreeMap::new();
    let mut calls = BTreeMap::new();
    let mut outcomes = Map::new();
    let mut listener: Option<ws::OneWayListener> = None;
    while let Some(request) = tokio::task::spawn_blocking(read).await.unwrap() {
        let f = &request["fixture"];
        let mut result = match request["operation"].as_str().unwrap() {
            "ws-stage-connect" => {
                let peer = ws::connect(f["port"].as_u64().unwrap() as u16, |key| ready(
                    (key == "welcome").then(|| "café".into())
                )).await.unwrap();
                peers.insert(f["connectionId"].as_str().unwrap().into(), Arc::new(peer));
                json!({})
            }
            "ws-stage-begin" => {
                let name: String = f["operationId"].as_str().unwrap().into();
                let peer = peers[f["connectionId"].as_str().unwrap()].clone();
                let service = f["service"].as_str().unwrap().into();
                let id = Uuid::parse_str(f["interactionId"].as_str().unwrap()).unwrap();
                outcomes.insert(name.clone(), Value::Null);
                calls.insert(name, tokio::spawn(operate(peer, service, id, Duration::from_millis(f["timeoutMs"].as_u64().unwrap()))));
                json!({})
            }
            "ws-stage-listen" => {
                let jobs = worker.clone();
                let ready = jobs_ready.clone();
                let queue = ws::listen_one_way(move |value| {
                    let (release, wait) = oneshot::channel();
                    {
                        let mut jobs = jobs.lock().unwrap();
                        jobs.jobs.push(value);
                        jobs.gates.push(Some(release));
                    }
                    ready.notify_one();
                    async { wait.await.unwrap(); }
                }, f["capacity"].as_u64().unwrap() as usize, f["startPaused"].as_bool().unwrap()).await.unwrap();
                let port = queue.listener.local_addr().port();
                listener = Some(queue);
                json!({"port":port})
            }
            "ws-stage-resume" => {
                listener.as_ref().unwrap().resume();
                json!({})
            }
            "ws-stage-job" => {
                let index = f["index"].as_u64().unwrap() as usize;
                loop {
                    let job = worker.lock().unwrap().jobs.get(index).cloned();
                    if let Some(job) = job { break json!({"job":job}); }
                    jobs_ready.notified().await;
                }
            }
            "ws-stage-complete" => {
                let index = f["index"].as_u64().unwrap() as usize;
                worker.lock().unwrap().gates[index].take().unwrap().send(()).unwrap();
                json!({})
            }
            "ws-stage-result" => {
                let name = f["operationId"].as_str().unwrap();
                if let Some(task) = calls.remove(name) {
                    outcomes.insert(name.into(), task.await.unwrap());
                }
                json!({"outcome":outcomes[name]})
            }
            "ws-stage-inspect" => {
                collect(&mut calls, &mut outcomes).await;
                json!({"outcomes":outcomes,"jobs":worker.lock().unwrap().jobs})
            }
            "ws-stage-finish" => {
                for (name, task) in std::mem::take(&mut calls) {
                    outcomes.insert(name, task.await.unwrap());
                }
                for (_, peer) in std::mem::take(&mut peers) { peer.close().await; }
                if let Some(queue) = listener.take() { queue.listener.shutdown().await.unwrap(); }
                json!({"outcomes":outcomes,"jobs":worker.lock().unwrap().jobs})
            }
            other => panic!("unexpected stage {other}"),
        };
        result["stageId"] = f["stageId"].clone();
        println!("{}", json!({"ok":true,"errors":[],"warnings":[],"result":result}));
        io::stdout().flush().unwrap();
    }
}
