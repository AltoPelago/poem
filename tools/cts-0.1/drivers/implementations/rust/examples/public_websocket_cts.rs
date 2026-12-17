use poem_http_experiment::{
    counter::CounterStore,
    websocket::{self as ws, HandoffOutcome, ReadOutcome},
};
use serde_json::{Value, json};
use std::{future::ready, io::{self, Write}, sync::{Arc, Mutex}, time::Duration};
use uuid::Uuid;

type History = Arc<Mutex<Vec<String>>>;

fn read() -> Value {
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn emit(result: Value) {
    println!("{}", json!({"ok":true,"errors":[],"warnings":[],"result":result}));
    io::stdout().flush().unwrap();
}

fn lookup(history: History) -> impl Fn(String) -> std::future::Ready<Option<String>> {
    move |key| {
        history.lock().unwrap().push(key.clone());
        ready((key == "welcome").then(|| "café".into()))
    }
}

fn terminal(outcome: ReadOutcome) -> Value {
    match outcome {
        ReadOutcome::Application(body) => {
            let body: Vec<Value> = body.into_iter().map(|record| json!({
                "path":record.get("path").unwrap(),
                "kind":record.get("kind").unwrap(),
                "value":record.get("value").unwrap(),
            })).collect();
            json!({"kind":"application","body":body})
        }
        ReadOutcome::ProtocolError(error_id) => json!({"kind":"protocol-error","errorId":error_id}),
        ReadOutcome::Unknown(reason) => json!({"kind":"unknown","reason":format!("{reason:?}").to_lowercase()}),
    }
}

async fn observe(port: u16, first: &Value) -> Value {
    emit(json!({"port":port}));
    validate(tokio::task::spawn_blocking(read).await.unwrap(), first)
}

fn validate(value: Value, first: &Value) -> Value {
    assert_eq!(value["operation"], "ws-observe");
    assert_eq!(value["case_id"], first["case_id"]);
    value["fixture"]["observationId"].clone()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let first = read();
    assert_eq!(first["lane"], "poem");
    let fixture = &first["fixture"];
    let service = fixture["service"].as_str().unwrap();
    let history = History::default();

    if first["operation"] == "ws-connect" {
        let port = fixture["port"].as_u64().unwrap() as u16;
        let id = Uuid::parse_str(fixture["interactionId"].as_str().unwrap()).unwrap();
        let peer = ws::connect(port, lookup(history.clone())).await.unwrap();
        let reading = tokio::task::spawn_blocking(read);
        let deadline = Duration::from_secs(5);
        let outcome = match service {
            "read" => terminal(peer.read_with_id("welcome", deadline, id).await.unwrap()),
            "mutation" => terminal(peer.increment_counter_with_id(deadline, id).await.unwrap()),
            "one-way" => match peer.send_one_way_with_id("café", deadline, id).await.unwrap() {
                HandoffOutcome::HandedOff => json!({"kind":"handed-off"}),
                HandoffOutcome::QueueFull => json!({"kind":"rejected","reason":"full"}),
                HandoffOutcome::Unknown(reason) => json!({"kind":"unknown","reason":format!("{reason:?}").to_lowercase()}),
            },
            _ => panic!("unknown service"),
        };
        let observation_id = validate(reading.await.unwrap(), &first);
        peer.close().await;
        emit(json!({"observationId":observation_id,"lookups":*history.lock().unwrap(),"outcome":outcome}));
        return;
    }

    assert_eq!(first["operation"], "ws-listen");
    let mut revision = None;
    let mut jobs = Vec::new();
    let mut before_resume = None;
    let observation_id = match service {
        "read" => {
            let listener = ws::listen(lookup(history.clone())).await.unwrap();
            let result = observe(listener.local_addr().port(), &first).await;
            listener.shutdown().await.unwrap();
            result
        }
        "mutation" => {
            let scratch = tempfile::tempdir().unwrap();
            let path = scratch.path().join("counter.sqlite");
            let store = CounterStore::open(&path).unwrap();
            assert_eq!(store.read().unwrap(), 0);
            let listener = ws::listen_mutation(store).await.unwrap();
            let result = observe(listener.local_addr().port(), &first).await;
            listener.shutdown().await.unwrap();
            revision = Some(CounterStore::open(path).unwrap().read().unwrap().to_string());
            result
        }
        "one-way" => {
            let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
            let listener = ws::listen_one_way(move |job| {
                send.send(job).unwrap();
                ready(())
            }, fixture["capacity"].as_u64().unwrap() as usize, fixture["startPaused"].as_bool().unwrap())
                .await.unwrap();
            let port = listener.listener.local_addr().port();
            let result = observe(port, &first).await;
            while let Ok(job) = receive.try_recv() { jobs.push(job); }
            before_resume = Some(jobs.clone());
            listener.resume();
            if jobs.is_empty() {
                jobs.push(receive.recv().await.unwrap());
            }
            let marker = "websocket CTS marker";
            let client = ws::connect(port, |_| ready(None)).await.unwrap();
            assert_eq!(client.send_one_way(marker, ws::DEFAULT_DEADLINE).await.unwrap(), HandoffOutcome::HandedOff);
            while let Some(job) = receive.recv().await {
                if job == marker { break; }
                jobs.push(job);
            }
            client.close().await;
            listener.listener.shutdown().await.unwrap();
            result
        }
        _ => panic!("unknown service"),
    };
    emit(json!({"observationId":observation_id,"lookups":*history.lock().unwrap(),
                "jobs":jobs,"revision":revision,"jobsBeforeResume":before_resume}));
}
