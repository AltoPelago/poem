use aes_telex::TelexRecord;

use crate::{
    body_record,
    counter::CounterStore,
    read_service::{read_value, value},
};

pub(crate) fn serve_counter(
    body: &[TelexRecord],
    store: &mut CounterStore,
) -> Option<Vec<TelexRecord>> {
    if body.first().and_then(|record| record.get("path")) == Some("$.key") {
        let mut read_failed = false;
        let response = read_value(body, |key| {
            if key != "counter" {
                return None;
            }
            match store.read() {
                Ok(revision) => Some(revision.to_string()),
                Err(_) => {
                    read_failed = true;
                    None
                }
            }
        });
        return (!read_failed).then_some(vec![response]);
    }
    if value(body, "$.operation") != Some("increment") {
        return Some(vec![body_record(
            "$.error",
            "StringLiteral",
            "invalid-mutation".into(),
        )]);
    }
    let revision = store.increment().ok()?;
    Some(vec![
        body_record("$.status", "StringLiteral", "committed".into()),
        body_record("$.revision", "NumberLiteral", revision.to_string()),
    ])
}
