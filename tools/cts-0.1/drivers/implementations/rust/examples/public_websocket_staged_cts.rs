use poem_http_experiment::{
    counter::CounterStore,
    websocket::{self as ws, HandoffOutcome, Peer, ReadOutcome},
};
use serde_json::{Value, json};
use std::{
    future::ready, io::{self, Write}, path::PathBuf, sync::{Arc, Mutex}, time::Duration,
};
use tokio::{sync::Notify, task::JoinHandle};
use uuid::Uuid;

fn read() -> Option<Value> {
    let mut line = String::new();
    (io::stdin().read_line(&mut line).unwrap() != 0).then(|| serde_json::from_str(&line).unwrap())
}

fn emit(result: Value) {
    println!("{}", json!({"ok":true,"errors":[],"warnings":[],"result":result}));
    io::stdout().flush().unwrap();
}

fn revision(path: Option<&PathBuf>) -> Option<String> {
    path.map(|file| CounterStore::open(file).unwrap().read().unwrap().to_string())
}

fn application(result: ReadOutcome) -> Value {
    match result {
        ReadOutcome::Application(body) => {
            let records: Vec<Value> = body.into_iter().map(|record| json!({
                "path":record.get("path").unwrap(),
                "kind":record.get("kind").unwrap(),
                "value":record.get("value").unwrap(),
            })).collect();
            json!({"kind":"application","body":records})
        }
        ReadOutcome::ProtocolError(id) => json!({"kind":"protocol-error","errorId":id}),
        ReadOutcome::Unknown(reason) => json!({"kind":"unknown","reason":format!("{reason:?}").to_lowercase()}),
    }
}

async fn run(peer: Arc<Peer>, id: Uuid, service: String, deadline: Duration) -> Value {
    match service.as_str() {
        "read" => application(peer.read_with_id("welcome", deadline, id).await.unwrap()),
        "mutation" => application(peer.increment_counter_with_id(deadline, id).await.unwrap()),
        "one-way" => match peer.send_one_way_with_id("café", deadline, id).await.unwrap() {
            HandoffOutcome::HandedOff => json!({"kind":"handed-off"}),
            HandoffOutcome::QueueFull => json!({"kind":"rejected","reason":"full"}),
            HandoffOutcome::Unknown(reason) => json!({"kind":"unknown","reason":format!("{reason:?}").to_lowercase()}),
        },
        _ => panic!("bad service"),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let jobs = Arc::new(Mutex::new(Vec::<String>::new()));
    let notified = Arc::new(Notify::new());
    let mut clock_guard: Option<JoinHandle<()>> = None;
    let mut last_clock = 0;
    let mut peer: Option<Arc<Peer>> = None;
    let mut operation: Option<JoinHandle<Value>> = None;
    let mut outcome = Value::Null;
    let mut counter_listener: Option<ws::Listener> = None;
    let mut one_way: Option<ws::OneWayListener> = None;
    let mut scratch = None;
    let mut path = None;

    while let Some(input) = tokio::task::spawn_blocking(read).await.unwrap() {
        assert_eq!(input["lane"], "poem");
        let fixture = &input["fixture"];
        let mut result = match input["operation"].as_str().unwrap() {
            "ws-stage-listen" => {
                if fixture["service"] == "mutation" {
                    let tmp = tempfile::tempdir().unwrap();
                    let db = tmp.path().join("counter.db");
                    let server = ws::listen_mutation(CounterStore::open(&db).unwrap()).await.unwrap();
                    let port = server.local_addr().port();
                    scratch = Some(tmp);
                    path = Some(db);
                    counter_listener = Some(server);
                    json!({"port":port})
                } else {
                    let observed = Arc::clone(&jobs);
                    let notified = Arc::clone(&notified);
                    let server = ws::listen_one_way(move |job| {
                        observed.lock().unwrap().push(job);
                        notified.notify_one();
                        ready(())
                    }, fixture["capacity"].as_u64().unwrap() as usize, fixture["startPaused"].as_bool().unwrap())
                        .await.unwrap();
                    let port = server.listener.local_addr().port();
                    one_way = Some(server);
                    json!({"port":port})
                }
            }
            "ws-stage-start" => {
                if let Some(previous) = peer.take() { previous.close().await; }
                let next = Arc::new(ws::connect(fixture["port"].as_u64().unwrap() as u16, |_| ready(None)).await.unwrap());
                if fixture["clock"] == "manual" {
                    tokio::time::pause();
                    ws::staged_cts_hold_expiry(fixture["expiry"] == "held");
                    // Keep one task runnable so time moves only via the stage command.
                    clock_guard = Some(tokio::spawn(async { loop { tokio::task::yield_now().await; } }));
                }
                outcome = Value::Null;
                operation = Some(tokio::spawn(run(
                    next.clone(), Uuid::parse_str(fixture["interactionId"].as_str().unwrap()).unwrap(),
                    fixture["service"].as_str().unwrap().into(), Duration::from_millis(fixture["timeoutMs"].as_u64().unwrap()),
                )));
                peer = Some(next);
                json!({})
            }
            "ws-stage-clock" => {
                let elapsed = fixture["elapsedMs"].as_u64().unwrap();
                tokio::time::advance(Duration::from_millis(elapsed - last_clock)).await;
                last_clock = elapsed;
                json!({})
            }
            "ws-stage-inspect" => {
                if operation.as_ref().is_some_and(JoinHandle::is_finished) {
                    outcome = operation.take().unwrap().await.unwrap();
                }
                json!({"outcome":outcome,"revision":revision(path.as_ref()), "jobs":*jobs.lock().unwrap()})
            }
            "ws-stage-result" => {
                if let Some(op) = operation.take() { outcome = op.await.unwrap(); }
                json!({"outcome":outcome})
            }
            "ws-stage-release" => {
                one_way.as_ref().unwrap().resume();
                while !jobs.lock().unwrap().iter().any(|job| job == "café") {
                    notified.notified().await;
                }
                json!({"jobs":*jobs.lock().unwrap()})
            }
            "ws-stage-finish" => {
                if let Some(task) = clock_guard.take() {
                    tokio::time::resume();
                    task.abort();
                }
                if let Some(peer) = peer.take() { peer.close().await; }
                if let Some(server) = counter_listener.take() { server.shutdown().await.unwrap(); }
                if let Some(server) = one_way.take() { server.listener.shutdown().await.unwrap(); }
                json!({"revision":revision(path.as_ref()), "jobs":*jobs.lock().unwrap()})
            }
            _ => panic!("bad stage"),
        };
        result["stageId"] = fixture["stageId"].clone();
        emit(result);
    }
    drop(scratch);
}
