use std::{env, error::Error, io, time::Duration};

use poem_http_experiment::{
    counter::CounterStore,
    http::{
        OneWayOutcome, ReadOutcome, Server, Unknown, increment_counter, listen_mutation_server,
        listen_one_way_server, listen_read_server, read_key, send_one_way,
    },
};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.as_slice() {
        [mode, listener, setting] if mode == "listen" => listen(listener, setting).await,
        [mode, operation, port, value] if mode == "send" => {
            let port = port.parse()?;
            let timeout = Duration::from_secs(3);
            let outcome = match operation.as_str() {
                "read" => terminal(read_key(port, value, timeout).await.map_err(input_error)?),
                "increment" => terminal(
                    increment_counter(port, timeout)
                        .await
                        .map_err(input_error)?,
                ),
                "handoff" => match send_one_way(port, value, timeout)
                    .await
                    .map_err(input_error)?
                {
                    OneWayOutcome::HandedOff => json!({"kind": "handed-off"}),
                    OneWayOutcome::Unknown(reason) => unknown(reason),
                },
                _ => return Err(bad_input("unknown client operation").into()),
            };
            println!("{outcome}");
            Ok(())
        }
        _ => Err(bad_input(
            "expected listen <listener> <setting> or send <operation> <port> <value>",
        )
        .into()),
    }
}

async fn listen(listener: &str, setting: &str) -> Result<()> {
    let (commands, mut input) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in io::stdin().lines() {
            if line.map_or(true, |line| commands.blocking_send(line).is_err()) {
                break;
            }
        }
    });

    match listener {
        "read" => {
            let server = listen_read_server(
                |key| {
                    println!("{}", json!({"event": "lookup", "value": key}));
                    (key == "welcome").then(|| "café".to_owned())
                },
                setting.parse()?,
            )
            .await?;
            ready(&server);
            wait_for_eof(&mut input).await?;
            server.shutdown().await?;
        }
        "mutation" => {
            let server = listen_mutation_server(CounterStore::open(setting)?, false).await?;
            ready(&server);
            wait_for_eof(&mut input).await?;
            server.shutdown().await?;
        }
        "one-way" => {
            let server = listen_one_way_server(
                |job| {
                    println!("{}", json!({"event": "job", "value": job}));
                    std::future::ready(())
                },
                setting.parse()?,
                true,
            )
            .await?;
            ready(&server.server);
            while let Some(command) = input.recv().await {
                if command != "resume" {
                    return Err(bad_input("unknown queue command").into());
                }
                server.resume();
            }
            server.server.shutdown().await?;
        }
        _ => return Err(bad_input("unknown listener").into()),
    }
    Ok(())
}

async fn wait_for_eof(input: &mut mpsc::Receiver<String>) -> io::Result<()> {
    match input.recv().await {
        None => Ok(()),
        Some(_) => Err(bad_input("unexpected command")),
    }
}

fn ready(server: &Server) {
    println!(
        "{}",
        json!({"event": "ready", "port": server.local_addr().port()})
    );
}

fn terminal(outcome: ReadOutcome) -> Value {
    match outcome {
        ReadOutcome::Application(body) => {
            let records: Vec<Map<String, Value>> = body
                .iter()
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

fn unknown(reason: Unknown) -> Value {
    match reason {
        Unknown::Timeout => json!({"kind": "unknown", "reason": "timeout"}),
        Unknown::Transport => json!({"kind": "unknown", "reason": "transport"}),
        Unknown::HttpStatus(status) => {
            json!({"kind": "unknown", "reason": "http-status", "status": status.as_u16()})
        }
        Unknown::Rejected(rejection) => json!({"kind": "unknown", "reason": rejection.reason()}),
    }
}

fn input_error(error: impl std::fmt::Debug) -> io::Error {
    bad_input(format!("{error:?}"))
}

fn bad_input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}
