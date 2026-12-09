use aes_telex::TelexRecord;

use crate::body_record;

pub(crate) fn value<'a>(body: &'a [TelexRecord], path: &str) -> Option<&'a str> {
    let [record] = body else {
        return None;
    };
    if record.get("path") != Some(path) || record.get("kind") != Some("StringLiteral") {
        return None;
    }
    record.get("value")
}

pub(crate) fn read_key(body: &[TelexRecord]) -> Option<&str> {
    value(body, "$.key").filter(|key| {
        key.len() <= 64
            && key.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    })
}

pub(crate) fn read_result(found: Option<String>) -> TelexRecord {
    match found {
        Some(value) => body_record("$.value", "StringLiteral", value),
        None => body_record("$.error", "StringLiteral", "not-found".into()),
    }
}

pub(crate) fn invalid_read() -> TelexRecord {
    body_record("$.error", "StringLiteral", "invalid-read".into())
}

pub(crate) fn read_value(
    body: &[TelexRecord],
    lookup: impl FnOnce(&str) -> Option<String>,
) -> TelexRecord {
    match read_key(body) {
        Some(key) => read_result(lookup(key)),
        None => invalid_read(),
    }
}
