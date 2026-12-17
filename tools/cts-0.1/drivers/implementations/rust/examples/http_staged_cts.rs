use poem_http_experiment::{
    counter::CounterStore,
    http::{self, OneWayOutcome, ReadOutcome, Unknown},
};
use serde_json::{Value, json};
use std::{
    future::ready, io::{self, Write}, path::PathBuf, sync::{Arc, Mutex}, time::Duration,
};
use tokio::{sync::Notify, task::JoinHandle};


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

fn unknown(reason: Unknown) -> Value {
    match reason {
        Unknown::Timeout => json!({"kind":"unknown","reason":"timeout"}),
        Unknown::Transport => json!({"kind":"unknown","reason":"transport"}),
        Unknown::Rejected(rejected) => json!({"kind":"unknown","reason":rejected.reason()}),
        Unknown::HttpStatus(status) => json!({"kind":"unknown","reason":"http-status","status":status.as_u16()}),
    }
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
        ReadOutcome::Unknown(reason) => unknown(reason),
    }
}

async fn run(port: u16, service: String, deadline: Duration) -> Value {
    match service.as_str() {
        "read" => application(http::read_key(port, "welcome", deadline).await.unwrap()),
        "mutation" => application(http::increment_counter(port, deadline).await.unwrap()),
        "one-way" => match http::send_one_way(port, "café", deadline).await.unwrap() {
            OneWayOutcome::HandedOff => json!({"kind":"handed-off"}),
            OneWayOutcome::Unknown(reason) => unknown(reason),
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
    let mut operation: Option<JoinHandle<Value>> = None;
    let mut outcome = Value::Null;
    let mut counter_listener: Option<http::Server> = None;
    let mut one_way: Option<http::OneWayServer> = None;
    let mut scratch = None;
    let mut path = None;

    while let Some(input) = tokio::task::spawn_blocking(read).await.unwrap() {
        assert_eq!(input["lane"], "poem");
        let fixture = &input["fixture"];
        let mut result = match input["operation"].as_str().unwrap() {
            "http-stage-listen" => {
                if fixture["service"] == "mutation" {
                    let tmp = tempfile::tempdir().unwrap();
                    let db = tmp.path().join("counter.db");
                    let server = http::listen_mutation_server(CounterStore::open(&db).unwrap(), false).await.unwrap();
                    let port = server.local_addr().port();
                    scratch = Some(tmp);
                    path = Some(db);
                    counter_listener = Some(server);
                    json!({"port":port})
                } else {
                    let observed = Arc::clone(&jobs);
                    let notified = Arc::clone(&notified);
                    let server = http::listen_one_way_server(move |job| {
                        observed.lock().unwrap().push(job);
                        notified.notify_one();
                        ready(())
                    }, fixture["capacity"].as_u64().unwrap() as usize, fixture["startPaused"].as_bool().unwrap())
                        .await.unwrap();
                    let port = server.server.local_addr().port();
                    one_way = Some(server);
                    json!({"port":port})
                }
            }
            "http-stage-start" => {
                let port = fixture["port"].as_u64().unwrap() as u16;
                if fixture["clock"] == "manual" {
                    tokio::time::pause();
                    http::staged_http_hold_expiry(fixture["expiry"] == "held");
                    // Keep one task runnable so time moves only via the stage command.
                    clock_guard = Some(tokio::spawn(async { loop { tokio::task::yield_now().await; } }));
                }
                outcome = Value::Null;
                operation = Some(tokio::spawn(run(
                    port,
                    fixture["service"].as_str().unwrap().into(), Duration::from_millis(fixture["timeoutMs"].as_u64().unwrap()),
                )));
                json!({})
            }
            "http-stage-clock" => {
                let elapsed = fixture["elapsedMs"].as_u64().unwrap();
                tokio::time::advance(Duration::from_millis(elapsed - last_clock)).await;
                last_clock = elapsed;
                json!({})
            }
            "http-stage-inspect" => {
                if operation.as_ref().is_some_and(JoinHandle::is_finished) {
                    outcome = operation.take().unwrap().await.unwrap();
                }
                json!({"outcome":outcome,"revision":revision(path.as_ref()), "jobs":*jobs.lock().unwrap()})
            }
            "http-stage-result" => {
                if let Some(op) = operation.take() { outcome = op.await.unwrap(); }
                json!({"outcome":outcome})
            }
            "http-stage-release" => {
                one_way.as_ref().unwrap().resume();
                while !jobs.lock().unwrap().iter().any(|job| job == "café") {
                    notified.notified().await;
                }
                json!({"jobs":*jobs.lock().unwrap()})
            }
            "http-stage-finish" => {
                if let Some(task) = clock_guard.take() {
                    tokio::time::resume();
                    task.abort();
                }
                if let Some(server) = counter_listener.take() { server.shutdown().await.unwrap(); }
                if let Some(server) = one_way.take() { server.server.shutdown().await.unwrap(); }
                json!({"outcome":outcome, "revision":revision(path.as_ref()), "jobs":*jobs.lock().unwrap()})
            }
            _ => panic!("bad stage"),
        };
        result["stageId"] = fixture["stageId"].clone();
        emit(result);
    }
    drop(scratch);
}
