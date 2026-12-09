use std::time::Duration;

use aes_telex::TelexRecord;
use http_body_util::Full;
use hyper::{
    Request, StatusCode, Version,
    body::Bytes,
    client::conn::http1,
    header::{
        CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HOST as HOST_HEADER,
        TRANSFER_ENCODING,
    },
};
use hyper_util::rt::TokioIo;
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};
use uuid::Uuid;

use super::{
    HOST, MAX_HEADER_BYTES, MEDIA_TYPE, PATH, Unknown, expired, has_representation, read_body,
};
use crate::{Message, Policy, Rejection, body_record, decode_for_policy, encode_message};

#[derive(Debug, PartialEq, Eq)]
pub enum ClientInputError {
    InvalidPort,
    InvalidDeadline,
    Representation(Rejection),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReadOutcome {
    Application(Vec<TelexRecord>),
    ProtocolError(String),
    Unknown(Unknown),
}

#[derive(Debug, PartialEq, Eq)]
pub enum OneWayOutcome {
    HandedOff,
    Unknown(Unknown),
}

pub async fn read_key(
    port: u16,
    key: &str,
    timeout: Duration,
) -> Result<ReadOutcome, ClientInputError> {
    send_single(port, "$.key", key, timeout).await
}

pub async fn increment_counter(
    port: u16,
    timeout: Duration,
) -> Result<ReadOutcome, ClientInputError> {
    send_single(port, "$.operation", "increment", timeout).await
}

async fn send_single(
    port: u16,
    path: &str,
    value: &str,
    timeout: Duration,
) -> Result<ReadOutcome, ClientInputError> {
    validate_input(port, timeout, value)?;
    let interaction_id = Uuid::new_v4().to_string();
    let message = Message::SingleInitiation {
        interaction_id: interaction_id.clone(),
        body: vec![body_record(path, "StringLiteral", value.into())],
    };
    let encoded = encode_message(message).map_err(ClientInputError::Representation)?;
    Ok(exchange(port, timeout, StatusCode::OK, encoded, |bytes| {
        let terminal = decode_for_policy(&bytes, Some(Policy::Single)).map_err(|reason| {
            Unknown::Rejected(if reason.interaction_id().is_some() {
                Rejection::Metadata
            } else {
                reason
            })
        })?;
        match terminal {
            Message::OneWayInitiation { .. } => Err(Unknown::Rejected(Rejection::Policy)),
            Message::SingleInitiation { .. } => Err(Unknown::Rejected(Rejection::Role)),
            Message::ApplicationResponse {
                interaction_id: id,
                body,
            } if id == interaction_id => Ok(ReadOutcome::Application(body)),
            Message::ProtocolError {
                interaction_id: id,
                error_id,
            } if id == interaction_id => Ok(ReadOutcome::ProtocolError(error_id)),
            _ => Err(Unknown::Rejected(Rejection::Correlation)),
        }
    })
    .await
    .unwrap_or_else(ReadOutcome::Unknown))
}

pub async fn send_one_way(
    port: u16,
    message: &str,
    timeout: Duration,
) -> Result<OneWayOutcome, ClientInputError> {
    validate_input(port, timeout, message)?;
    let encoded = encode_message(Message::OneWayInitiation {
        interaction_id: None,
        body: vec![body_record("$.message", "StringLiteral", message.into())],
    })
    .map_err(ClientInputError::Representation)?;
    Ok(
        exchange(port, timeout, StatusCode::NO_CONTENT, encoded, |bytes| {
            if bytes.is_empty() {
                Ok(OneWayOutcome::HandedOff)
            } else {
                Err(Unknown::Rejected(Rejection::Representation))
            }
        })
        .await
        .unwrap_or_else(OneWayOutcome::Unknown),
    )
}

fn validate_input(port: u16, timeout: Duration, value: &str) -> Result<(), ClientInputError> {
    if port == 0 {
        return Err(ClientInputError::InvalidPort);
    }
    if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&timeout) {
        return Err(ClientInputError::InvalidDeadline);
    }
    if value.len() > 4090 {
        return Err(ClientInputError::Representation(Rejection::Representation));
    }
    Ok(())
}

async fn exchange<T>(
    port: u16,
    timeout: Duration,
    expected: StatusCode,
    encoded: String,
    complete: impl FnOnce(Bytes) -> Result<T, Unknown>,
) -> Result<T, Unknown> {
    let deadline = Instant::now() + timeout;
    let result = timeout_at(deadline, async {
        let stream = TcpStream::connect((HOST, port))
            .await
            .map_err(|_| Unknown::Transport)?;
        let (mut sender, connection) = http1::Builder::new()
            .max_header_size(MAX_HEADER_BYTES)
            .handshake(TokioIo::new(stream))
            .await
            .map_err(|_| Unknown::Transport)?;
        let request = Request::post(PATH)
            .version(Version::HTTP_11)
            .header(HOST_HEADER, format!("{HOST}:{port}"))
            .header(CONNECTION, "close")
            .header(CONTENT_TYPE, MEDIA_TYPE)
            .header(CONTENT_LENGTH, encoded.len())
            .body(Full::new(Bytes::from(encoded)))
            .map_err(|_| Unknown::Transport)?;
        let body = async move {
            let reply = sender
                .send_request(request)
                .await
                .map_err(|_| Unknown::Transport)?;
            if reply.status() != expected {
                return Err(Unknown::HttpStatus(reply.status()));
            }
            let headers = reply.headers();
            let valid = if expected == StatusCode::NO_CONTENT {
                [
                    CONTENT_LENGTH,
                    TRANSFER_ENCODING,
                    CONTENT_TYPE,
                    CONTENT_ENCODING,
                ]
                .iter()
                .all(|name| !headers.contains_key(name))
            } else {
                has_representation(headers)
            };
            if reply.version() != Version::HTTP_11 || !valid {
                return Err(Unknown::Rejected(Rejection::Representation));
            }
            read_body(reply.into_body()).await
        };
        // Drive the same connection through settlement, including parser failures after headers.
        let (bytes, parts) = tokio::try_join!(body, async {
            connection
                .without_shutdown()
                .await
                .map_err(|_| Unknown::Transport)
        })?;
        if !parts.read_buf.is_empty() {
            return Err(Unknown::Transport);
        }
        complete(bytes)
    })
    .await;
    if expired(deadline) {
        return Err(Unknown::Timeout);
    }
    result.unwrap_or(Err(Unknown::Timeout))
}
