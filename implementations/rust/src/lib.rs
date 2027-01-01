//! Telex representation and POEM metadata for the experimental transport bindings.

pub mod counter;
mod counter_service;
mod envelope;
pub mod http;
mod queue;
mod read_service;
pub mod websocket;

use aes_telex::TelexRecord;
pub use envelope::{
    MAX_BODY_BYTES, Message, Rejection, decode_envelope, decode_message, encode_message,
    envelope_records, wire_limits,
};
use envelope::{Policy, decode_for_policy};

fn body_record(path: &str, kind: &str, value: String) -> TelexRecord {
    TelexRecord::new(vec![
        ("path".into(), path.into()),
        ("kind".into(), kind.into()),
        ("value".into(), value),
    ])
}
