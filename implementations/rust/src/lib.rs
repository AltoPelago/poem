//! Telex representation and POEM metadata for the experimental transport bindings.

pub mod counter;
mod counter_service;
pub mod http;
mod queue;
mod read_service;
pub mod websocket;

use aes_telex::{
    AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, TelexLimits, TelexRecord,
    encode_telex_with_projection_and_limits, parse_telex_with_limits,
    validate_telex_records_with_projection_and_limits,
};

pub const MAX_BODY_BYTES: usize = 16_384;

const HEADER: &str = "$.poem";
const PROTOCOL: &str = "poem.v1";
const SINGLE_POLICY: &str = "poem.single.v1";
const ONE_WAY_POLICY: &str = "poem.oneway.v1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    SingleInitiation {
        interaction_id: String,
        body: Vec<TelexRecord>,
    },
    OneWayInitiation {
        interaction_id: Option<String>,
        body: Vec<TelexRecord>,
    },
    ApplicationResponse {
        interaction_id: String,
        body: Vec<TelexRecord>,
    },
    ProtocolError {
        interaction_id: String,
        error_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rejection {
    Representation,
    Metadata,
    Protocol,
    Policy,
    Role,
    Correlation,
    ExtraInitiationMetadata { interaction_id: String },
}

impl Rejection {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Representation => "representation",
            Self::Metadata | Self::ExtraInitiationMetadata { .. } => "metadata",
            Self::Protocol => "protocol",
            Self::Policy => "policy",
            Self::Role => "role",
            Self::Correlation => "correlation",
        }
    }

    pub fn interaction_id(&self) -> Option<&str> {
        match self {
            Self::ExtraInitiationMetadata { interaction_id } => Some(interaction_id),
            _ => None,
        }
    }
}

/// Decode one complete canonical POEM message. A correlation ID on an error
/// identifies a validated initiation prefix; disclosure belongs to the listener.
pub fn decode_message(bytes: &[u8]) -> Result<Message, Rejection> {
    decode_for_policy(bytes, None)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy {
    Single,
    OneWay,
}

fn decode_for_policy(bytes: &[u8], expected: Option<Policy>) -> Result<Message, Rejection> {
    if bytes.len() > MAX_BODY_BYTES {
        return Err(Rejection::Representation);
    }
    let text = str::from_utf8(bytes).map_err(|_| Rejection::Representation)?;
    let limits = wire_limits();
    let parsed = parse_telex_with_limits(text, &limits).map_err(|_| Rejection::Representation)?;
    let projection = Some(AEON_DOCUMENT_PROJECTION);
    if !parsed.canonical
        || !parsed.profile_explicit
        || parsed.profile != COMPLETE_AES_PROFILE
        || !parsed.projection_explicit
        || parsed.projection.as_deref() != projection
        || !validate_telex_records_with_projection_and_limits(
            &parsed.records,
            COMPLETE_AES_PROFILE,
            projection,
            &[],
            &limits,
        )
        .valid
    {
        return Err(Rejection::Representation);
    }
    let canonical = encode_telex_with_projection_and_limits(
        &parsed.records,
        Some(COMPLETE_AES_PROFILE),
        projection,
        &limits,
    )
    .map_err(|_| Rejection::Representation)?;
    if canonical != text {
        return Err(Rejection::Representation);
    }
    decode_envelope_for_policy(parsed.records, expected)
}

/// Check POEM metadata only. Call after validating the complete canonical carrier.
pub fn decode_envelope(records: Vec<TelexRecord>) -> Result<Message, Rejection> {
    decode_envelope_for_policy(records, None)
}

fn decode_envelope_for_policy(
    records: Vec<TelexRecord>,
    expected: Option<Policy>,
) -> Result<Message, Rejection> {
    let (headers, body): (Vec<_>, Vec<_>) = records
        .into_iter()
        .partition(|record| record.contains("header"));
    decode_metadata(&headers, body, expected)
}

pub fn wire_limits() -> TelexLimits {
    TelexLimits {
        max_input_bytes: MAX_BODY_BYTES,
        max_decoded_payload_bytes: 8_192,
        max_line_bytes: 4_096,
        max_events: 64,
        max_path_depth: 16,
        ..TelexLimits::default()
    }
}

pub fn envelope_records(message: Message) -> Result<Vec<TelexRecord>, Rejection> {
    let (policy, role, id, error, body) = match message {
        Message::SingleInitiation {
            interaction_id,
            body,
        } => (
            SINGLE_POLICY,
            "initiation",
            Some(interaction_id),
            None,
            body,
        ),
        Message::OneWayInitiation {
            interaction_id,
            body,
        } => (ONE_WAY_POLICY, "initiation", interaction_id, None, body),
        Message::ApplicationResponse {
            interaction_id,
            body,
        } => (
            SINGLE_POLICY,
            "application-response",
            Some(interaction_id),
            None,
            body,
        ),
        Message::ProtocolError {
            interaction_id,
            error_id,
        } => (
            SINGLE_POLICY,
            "protocol-error",
            Some(interaction_id),
            Some(error_id),
            Vec::new(),
        ),
    };
    let mut records = vec![TelexRecord::new(vec![
        ("header".into(), HEADER.into()),
        ("kind".into(), "ObjectNode".into()),
    ])];
    let mut header = |field: &str, value: String| {
        records.push(TelexRecord::new(vec![
            ("header".into(), format!("{HEADER}.{field}")),
            ("kind".into(), "StringLiteral".into()),
            ("value".into(), value),
        ]));
    };
    header("protocol", PROTOCOL.into());
    header("policy", policy.into());
    header("role", role.into());
    if let Some(id) = id {
        header("interaction", id);
    }
    if let Some(error) = error {
        header("error", error);
    }
    let limits = wire_limits();
    if body.len() > limits.max_events - records.len()
        || body.iter().any(|record| {
            record
                .get("value")
                .is_some_and(|value| value.len() > limits.max_line_bytes - 6)
        })
    {
        return Err(Rejection::Representation);
    }
    records.extend(body);
    Ok(records)
}

pub fn encode_message(message: Message) -> Result<String, Rejection> {
    let records = envelope_records(message)?;
    let limits = wire_limits();
    let text = encode_telex_with_projection_and_limits(
        &records,
        Some(COMPLETE_AES_PROFILE),
        Some(AEON_DOCUMENT_PROJECTION),
        &limits,
    )
    .map_err(|_| Rejection::Representation)?;
    decode_message(text.as_bytes())?;
    Ok(text)
}

fn body_record(path: &str, kind: &str, value: String) -> TelexRecord {
    TelexRecord::new(vec![
        ("path".into(), path.into()),
        ("kind".into(), kind.into()),
        ("value".into(), value),
    ])
}

fn decode_metadata(
    headers: &[TelexRecord],
    body: Vec<TelexRecord>,
    expected: Option<Policy>,
) -> Result<Message, Rejection> {
    let root = headers.first().ok_or(Rejection::Metadata)?;
    if root.get("header") != Some(HEADER)
        || root.get("kind") != Some("ObjectNode")
        || root.fields().len() != 2
    {
        return Err(Rejection::Metadata);
    }
    if header_value(headers.get(1), "protocol")? != PROTOCOL {
        return Err(Rejection::Protocol);
    }
    let policy = match header_value(headers.get(2), "policy")? {
        SINGLE_POLICY => Policy::Single,
        ONE_WAY_POLICY => Policy::OneWay,
        _ => return Err(Rejection::Policy),
    };
    if expected.is_some_and(|expected| expected != policy) {
        return Err(Rejection::Policy);
    }
    let role = header_value(headers.get(3), "role")?;
    if policy == Policy::OneWay {
        if role != "initiation" {
            return Err(Rejection::Role);
        }
        if headers.len() > 5 {
            return Err(Rejection::Metadata);
        }
        return Ok(Message::OneWayInitiation {
            interaction_id: headers
                .get(4)
                .map(|record| interaction(Some(record)))
                .transpose()?,
            body,
        });
    }

    if !matches!(
        role,
        "initiation" | "application-response" | "protocol-error"
    ) {
        return Err(Rejection::Role);
    }
    let interaction_id = interaction(headers.get(4))?;
    match role {
        "initiation" if headers.len() == 5 => Ok(Message::SingleInitiation {
            interaction_id,
            body,
        }),
        "initiation" => Err(Rejection::ExtraInitiationMetadata { interaction_id }),
        "application-response" if headers.len() == 5 => Ok(Message::ApplicationResponse {
            interaction_id,
            body,
        }),
        "protocol-error" if headers.len() == 6 && body.is_empty() => {
            let error_id = header_value(headers.get(5), "error")?;
            if !valid_error_id(error_id) {
                return Err(Rejection::Metadata);
            }
            Ok(Message::ProtocolError {
                interaction_id,
                error_id: error_id.to_owned(),
            })
        }
        _ => Err(Rejection::Metadata),
    }
}

fn header_value<'a>(record: Option<&'a TelexRecord>, name: &str) -> Result<&'a str, Rejection> {
    let record = record.ok_or(Rejection::Metadata)?;
    if record
        .get("header")
        .and_then(|path| path.strip_prefix(HEADER))
        .and_then(|path| path.strip_prefix('.'))
        != Some(name)
        || record.get("kind") != Some("StringLiteral")
        || record.fields().len() != 3
    {
        return Err(Rejection::Metadata);
    }
    record.get("value").ok_or(Rejection::Metadata)
}

fn interaction(record: Option<&TelexRecord>) -> Result<String, Rejection> {
    let id = header_value(record, "interaction")?;
    let bytes = id.as_bytes();
    if bytes.len() != 36
        || bytes[14] != b'4'
        || !matches!(bytes[19], b'8' | b'9' | b'a' | b'b')
        || !bytes.iter().enumerate().all(|(i, byte)| match i {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'),
        })
    {
        return Err(Rejection::Correlation);
    }
    Ok(id.to_owned())
}

fn valid_error_id(id: &str) -> bool {
    id.len() <= 64
        && id.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && id.split(['.', '-']).all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}
