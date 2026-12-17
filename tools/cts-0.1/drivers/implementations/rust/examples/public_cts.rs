use aes_telex::TelexRecord;
use base64::Engine;
use poem_http_experiment::{
    Message, decode_message,
    counter::CounterStore,
    http::{DEFAULT_DEADLINE, OneWayOutcome, listen_mutation_server, listen_one_way_server, listen_read_server, send_one_way},
};
use serde_json::{Value, json};
use std::{io::{self, Write}, sync::{Arc, Mutex}};

fn read() -> Value {
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn output(result: Value) {
    println!("{}", json!({"ok":true,"errors":[],"warnings":[],"result":result}));
    io::stdout().flush().unwrap();
}

async fn observe(port: u16, case: &Value) -> (u64, String) {
    output(json!({"port":port}));
    let observation = tokio::task::spawn_blocking(read).await.unwrap();
    assert_eq!(observation["operation"], "observe");
    assert_eq!(&observation["case_id"], case);
    let fixture = &observation["fixture"];
    (fixture["status"].as_u64().unwrap(), fixture["observationId"].as_str().unwrap().into())
}

fn records(body: Vec<TelexRecord>) -> Vec<Value> {
    body.into_iter().map(|record| {
        json!({"path":record.get("path").unwrap(),"kind":record.get("kind").unwrap(),"value":record.get("value").unwrap()})
    }).collect()
}

fn decode(data: &[u8]) -> Value {
    let message = match decode_message(data) {
        Ok(Message::SingleInitiation {interaction_id, body}) =>
            json!({"policy":"poem.single.v1","role":"initiation","interactionId":interaction_id,"body":records(body)}),
        Ok(Message::OneWayInitiation {interaction_id, body}) => {
            let mut value = json!({"policy":"poem.oneway.v1","role":"initiation","body":records(body)});
            if let Some(id) = interaction_id { value["interactionId"] = json!(id); }
            value
        }
        Ok(Message::ApplicationResponse {interaction_id,body}) =>
            json!({"policy":"poem.single.v1","role":"application-response","interactionId":interaction_id,"body":records(body)}),
        Ok(Message::ProtocolError {interaction_id,error_id}) =>
            json!({"policy":"poem.single.v1","role":"protocol-error","interactionId":interaction_id,"errorId":error_id}),
        Err(error) => {
            let mut rejection = json!({"reason":error.reason()});
            if let Some(id) = error.interaction_id() { rejection["interactionId"] = json!(id); }
            return json!({"rejection":rejection});
        }
    };
    json!({"message":message})
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let input = read();
    assert_eq!(input["lane"], "poem");
    let fixture = &input["fixture"];
    if input["operation"] == "decode" {
        let bytes = base64::engine::general_purpose::STANDARD.decode(fixture["bytes"].as_str().unwrap()).unwrap();
        output(decode(&bytes));
        return;
    }
    assert_eq!(input["operation"], "listen");
    let disclose = fixture["discloseProtocolErrors"].as_bool().unwrap();
    let case = &input["case_id"];
    let lookups = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut jobs = Vec::new();
    let mut before_resume = None;
    let mut revision = None;
    let observation_id = match fixture["listener"].as_str().unwrap() {
        "read" => {
            let history = Arc::clone(&lookups);
            let peer = listen_read_server(move |key| {
                history.lock().unwrap().push(key.into());
                (key == "welcome").then(|| "café".into())
            }, disclose).await.unwrap();
            let (_, observation_id) = observe(peer.local_addr().port(), case).await;
            peer.shutdown().await.unwrap();
            observation_id
        }
        "mutation" => {
            let scratch = tempfile::tempdir().unwrap();
            let path = scratch.path().join("counter.sqlite");
            let store = CounterStore::open(&path).unwrap();
            assert_eq!(store.read().unwrap(),0);
            let peer = listen_mutation_server(store, disclose).await.unwrap();
            let (_, observation_id) = observe(peer.local_addr().port(), case).await;
            peer.shutdown().await.unwrap();
            revision = Some(CounterStore::open(&path).unwrap().read().unwrap().to_string());
            observation_id
        }
        "one-way" => {
            assert!(!disclose);
            let (sender, mut deliveries) = tokio::sync::mpsc::unbounded_channel();
            let peer = listen_one_way_server(move |job| {
                sender.send(job).unwrap();
                std::future::ready(())
            }, 1, true).await.unwrap();
            let port = peer.server.local_addr().port();
            let (status, observation_id) = observe(port, case).await;
            while let Ok(job) = deliveries.try_recv() { jobs.push(job); }
            before_resume = Some(jobs.clone());
            if status == 204 && jobs.is_empty() {
                peer.resume();
                jobs.push(deliveries.recv().await.unwrap());
            }
            let marker = "public CTS queue marker";
            assert_eq!(send_one_way(port, marker, DEFAULT_DEADLINE).await, Ok(OneWayOutcome::HandedOff));
            peer.resume();
            while let Some(job) = deliveries.recv().await {
                if job == marker { break; }
                jobs.push(job);
            }
            peer.server.shutdown().await.unwrap();
            observation_id
        }
        name => panic!("unknown listener {name}"),
    };
    let lookups = lookups.lock().unwrap();
    output(json!({"observationId": observation_id,"lookups":*lookups,"jobs":jobs,"revision":revision,"jobsBeforeResume":before_resume}));
}
