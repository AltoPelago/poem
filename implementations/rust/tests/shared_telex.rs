mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use aes_telex::{
    AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, TELEX_VERSION, TelexRecord,
    encode_telex_with_projection,
};
use poem_http_experiment::{MAX_BODY_BYTES, Message, Rejection, decode_message};
use poem_http_experiment::{
    counter::CounterStore,
    http::{
        DEFAULT_DEADLINE, OneWayOutcome, listen_mutation_server, listen_one_way_server,
        listen_read_server, send_one_way,
    },
};
use serde::{
    Deserialize,
    de::{MapAccess, Visitor, value::MapAccessDeserializer},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    binding: Value,
    files: BTreeMap<String, Named<Fixture>>,
    cases: Vec<Named<HttpCase>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HttpCase {
    id: String,
    listener: Listener,
    disclose_protocol_errors: bool,
    request: String,
    response: Named<ExpectedResponse>,
    effects: Named<Effects>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Listener {
    Read,
    Mutation,
    OneWay,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExpectedResponse {
    status: u16,
    #[serde(deserialize_with = "nullable")]
    content_type: Option<String>,
    #[serde(deserialize_with = "nullable")]
    body: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Effects {
    lookups: Vec<String>,
    jobs: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    revision: Option<String>,
}

fn nullable<'de, D, T>(parser: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(parser)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    bytes: usize,
    sha256: String,
    decoder: Named<Expectation>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Expectation {
    Message { message: Named<ExpectedMessage> },
    Rejection { rejection: Named<ExpectedRejection> },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExpectedMessage {
    policy: String,
    role: String,
    #[serde(default, deserialize_with = "optional_field")]
    interaction_id: Option<String>,
    #[serde(default, deserialize_with = "optional_field")]
    body: Option<Vec<Named<ExpectedRecord>>>,
    #[serde(default, deserialize_with = "optional_field")]
    error_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedRecord {
    path: String,
    kind: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExpectedRejection {
    reason: String,
    #[serde(default, deserialize_with = "optional_field")]
    interaction_id: Option<String>,
}

// Serde also accepts positional arrays for derived structs. The manifest
// uses named JSON objects, including nested body and rejection records.
struct Named<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Named<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(NamedObject(PhantomData))
    }
}

struct NamedObject<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for NamedObject<T> {
    type Value = Named<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a named JSON object")
    }

    fn visit_map<M: MapAccess<'de>>(self, fields: M) -> Result<Self::Value, M::Error> {
        // Forward the original fields so Serde can reject duplicate struct keys.
        T::deserialize(MapAccessDeserializer::new(fields)).map(Named)
    }
}

// The defaults handle missing keys. Present keys must carry a typed value.
fn optional_field<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn vector_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../vectors/http")
}

fn manifest() -> Manifest {
    let bytes = fs::read(vector_dir().join("manifest.json")).expect("read shared manifest");
    let Named(manifest) =
        serde_json::from_slice::<Named<Manifest>>(&bytes).expect("decode v1 vector manifest");
    assert_eq!(manifest.version, 1);
    manifest
}

#[tokio::test]
async fn shared_http_cases_run_on_rust_listeners() {
    let manifest = manifest();
    let mut seen = BTreeSet::new();
    let mut referenced = BTreeSet::new();
    for Named(case) in &manifest.cases {
        assert!(
            !case.id.is_empty() && seen.insert(&case.id),
            "duplicate or empty case ID"
        );
        assert!(
            manifest.files.contains_key(&case.request),
            "{}: missing request",
            case.id
        );
        referenced.insert(&case.request);
        if let Some(file) = &case.response.0.body {
            assert!(
                manifest.files.contains_key(file),
                "{}: missing response",
                case.id
            );
            referenced.insert(file);
        }
        tokio::time::timeout(Duration::from_secs(8), run_http_case(case))
            .await
            .unwrap_or_else(|_| panic!("{} exceeded its test deadline", case.id));
    }
    assert_eq!(referenced, manifest.files.keys().collect::<BTreeSet<_>>());
}

async fn run_http_case(case: &HttpCase) {
    let expected = &case.response.0;
    let lookups = Arc::new(Mutex::new(Vec::new()));
    let mut jobs = Vec::new();
    let mut revision = None;
    let reply = match case.listener {
        Listener::Read => {
            let observed = lookups.clone();
            let server = listen_read_server(
                move |key| {
                    observed.lock().expect("lookups").push(key.into());
                    (key == "welcome").then(|| "café".into())
                },
                case.disclose_protocol_errors,
            )
            .await
            .expect("read server");
            let reply =
                support::post(server.local_addr().port(), fixture_bytes(&case.request)).await;
            server.shutdown().await.expect("drain read server");
            reply
        }
        Listener::Mutation => {
            let dir = tempfile::tempdir().expect("counter temp directory");
            let path = dir.path().join("counter.db");
            let store = CounterStore::open(&path).expect("counter");
            assert_eq!(store.read().expect("initial revision"), 0);
            let server = listen_mutation_server(store, case.disclose_protocol_errors)
                .await
                .expect("mutation server");
            let reply =
                support::post(server.local_addr().port(), fixture_bytes(&case.request)).await;
            server.shutdown().await.expect("drain mutation server");
            let counter = CounterStore::open(&path).expect("reopen counter");
            revision = Some(counter.read().expect("persisted revision").to_string());
            reply
        }
        Listener::OneWay => {
            assert!(
                !case.disclose_protocol_errors,
                "one-way has no disclosure option"
            );
            let (sender, mut delivered) = tokio::sync::mpsc::unbounded_channel();
            let listener = listen_one_way_server(
                move |job| {
                    let _ = sender.send(job);
                    std::future::ready(())
                },
                1,
                true,
            )
            .await
            .expect("one-way listener");
            let port = listener.server.local_addr().port();
            let reply = support::post(port, fixture_bytes(&case.request)).await;
            assert!(
                matches!(
                    delivered.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ),
                "paused worker ran"
            );
            if reply.status == hyper::StatusCode::NO_CONTENT {
                for name in ["content-length", "transfer-encoding"] {
                    assert!(!reply.headers.contains_key(name), "204 carried {name}");
                }
                listener.resume();
                jobs.push(delivered.recv().await.expect("accepted job runs"));
            }
            let marker = "shared vector queue marker";
            assert_eq!(
                send_one_way(port, marker, DEFAULT_DEADLINE).await,
                Ok(OneWayOutcome::HandedOff)
            );
            listener.resume();
            loop {
                let job = delivered.recv().await.expect("FIFO marker runs");
                if job == marker {
                    break;
                }
                jobs.push(job);
            }
            listener
                .server
                .shutdown()
                .await
                .expect("drain one-way server");
            reply
        }
    };
    assert_eq!(
        reply.status.as_u16(),
        expected.status,
        "{}: HTTP status",
        case.id
    );
    let content_type = reply
        .headers
        .get_all(hyper::header::CONTENT_TYPE)
        .iter()
        .map(|v| v.to_str().expect("ASCII content type"))
        .collect::<Vec<_>>();
    assert_eq!(
        content_type,
        expected
            .content_type
            .as_deref()
            .into_iter()
            .collect::<Vec<_>>(),
        "{}: content type",
        case.id
    );
    assert!(
        !reply.headers.contains_key(hyper::header::CONTENT_ENCODING),
        "{}: transport coding",
        case.id
    );
    let bytes = expected
        .body
        .as_deref()
        .map(fixture_bytes)
        .unwrap_or_default();
    assert_eq!(&reply.body[..], bytes, "{}: exact response bytes", case.id);
    let effects = Effects {
        lookups: lookups.lock().expect("lookup report").clone(),
        jobs,
        revision,
    };
    assert_eq!(
        &effects, &case.effects.0,
        "{}: application effects",
        case.id
    );
}

fn fixture_bytes(name: &str) -> Vec<u8> {
    fs::read(vector_dir().join(name)).unwrap_or_else(|error| panic!("read {name}: {error}"))
}

#[test]
fn shared_manifest_pins_binding_and_fixture_bytes() {
    let manifest = manifest();
    assert_eq!(
        manifest.binding,
        json!({
            "httpVersion": "1.1", "method": hyper::Method::POST.as_str(), "path": "/poem",
            "mediaType": "application/vnd.aeon.poem-experiment+telex", "telexVersion": TELEX_VERSION,
            "profile": COMPLETE_AES_PROFILE, "projection": AEON_DOCUMENT_PROJECTION,
        }),
    );
    let names: BTreeSet<_> = fs::read_dir(vector_dir())
        .expect("list shared fixtures")
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .into_string()
                .expect("UTF-8 file name")
        })
        .filter(|name| name.ends_with(".telex") || name.ends_with(".bin"))
        .collect();
    assert_eq!(
        manifest.files.keys().cloned().collect::<BTreeSet<_>>(),
        names
    );
    for (name, Named(fixture)) in manifest.files {
        let bytes = fixture_bytes(&name);
        assert_eq!(bytes.len(), fixture.bytes, "{name}: byte length");
        let digest: String = Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(digest, fixture.sha256, "{name}: SHA-256");
    }
}

#[test]
fn accepted_vectors_decode_and_reproduce_exact_bytes() {
    let mut checked = 0;
    for (name, Named(fixture)) in manifest().files {
        if let Expectation::Message {
            message: Named(message),
        } = fixture.decoder.0
        {
            let (expected, encoded) = reproduce(&message);
            let bytes = fixture_bytes(&name);
            assert_eq!(
                decode_message(&bytes),
                Ok(expected),
                "{name}: decoded values"
            );
            assert_eq!(
                encoded.as_bytes(),
                bytes,
                "{name}: independently written bytes"
            );
            checked += 1;
        }
    }
    assert!(checked > 0, "manifest must contain accepted vectors");
}

#[test]
fn rejected_vectors_match_reason_and_disclosure_scope() {
    let mut checked = 0;
    for (name, Named(fixture)) in manifest().files {
        if let Expectation::Rejection {
            rejection: Named(rejection),
        } = fixture.decoder.0
        {
            let actual = decode_message(&fixture_bytes(&name)).unwrap_err();
            assert_eq!(
                actual.reason(),
                rejection.reason,
                "{name}: rejection reason"
            );
            assert_eq!(
                actual.interaction_id(),
                rejection.interaction_id.as_deref(),
                "{name}: disclosure scope"
            );
            checked += 1;
        }
    }
    assert!(checked > 0, "manifest must contain rejection vectors");
}

#[test]
fn omitted_decoder_fields_cannot_be_replaced_by_null() {
    let data: Value =
        serde_json::from_slice(&fixture_bytes("manifest.json")).expect("read manifest JSON");
    for (file, object, field) in [
        ("read-missing-metadata.telex", "rejection", "interactionId"),
        ("one-way-request.telex", "message", "interactionId"),
        ("read-request.telex", "message", "errorId"),
        ("read-invalid-metadata-error.telex", "message", "body"),
    ] {
        let mut expected = data["files"][file]["decoder"].clone();
        assert!(serde_json::from_value::<Named<Expectation>>(expected.clone()).is_ok());
        let object = expected[object]
            .as_object_mut()
            .expect("decoder expectation");
        assert!(object.insert(field.into(), Value::Null).is_none());
        assert!(
            serde_json::from_value::<Named<Expectation>>(expected).is_err(),
            "{file}: {field}"
        );
    }
}

#[test]
fn fixture_expectations_require_named_objects() {
    let data: Value =
        serde_json::from_slice(&fixture_bytes("manifest.json")).expect("read manifest JSON");
    let files = &data["files"];
    let read = &files["read-request.telex"];
    let mut body_tuple = read["decoder"].clone();
    body_tuple["message"]["body"][0] = json!(["$.key", "StringLiteral", "welcome"]);
    let mut rejection_tuple = files["read-missing-projection.telex"]["decoder"].clone();
    rejection_tuple["rejection"] = json!(["representation"]);

    assert!(serde_json::from_value::<Named<Expectation>>(read["decoder"].clone()).is_ok());
    assert!(serde_json::from_value::<Named<Expectation>>(body_tuple).is_err());
    assert!(serde_json::from_value::<Named<Expectation>>(rejection_tuple).is_err());
    assert!(
        serde_json::from_value::<Named<Fixture>>(json!([
            read["bytes"],
            read["sha256"],
            read["decoder"]
        ]))
        .is_err()
    );
    assert!(
        serde_json::from_value::<Named<Manifest>>(json!([
            data["version"],
            data["binding"],
            files,
            data["cases"]
        ]))
        .is_err()
    );
}

#[test]
fn duplicate_decoder_fields_cannot_hide_invalid_expectations() {
    let valid = r#"{"rejection":{"reason":"metadata","interactionId":"574f9552-ccce-4611-a742-5adaed4acb9f"}}"#;
    assert!(serde_json::from_str::<Named<Expectation>>(valid).is_ok());
    let duplicate_id = valid.replace(
        r#""interactionId":"#,
        r#""interactionId":null,"interactionId":"#,
    );
    let duplicate_reason = valid.replace(r#""reason":"#, r#""reason":"representation","reason":"#);
    assert!(serde_json::from_str::<Named<Expectation>>(&duplicate_id).is_err());
    assert!(serde_json::from_str::<Named<Expectation>>(&duplicate_reason).is_err());
}

// Build the golden messages from the manifest's logical values, without parsing
// the golden bytes. The Rust AES writer decides their canonical Telex spelling.
fn reproduce(expected: &ExpectedMessage) -> (Message, String) {
    const ROOT: &str = r#"$.["aeon:poem"]"#;
    let mut headers = vec![TelexRecord::new(vec![
        ("header".into(), ROOT.into()),
        ("kind".into(), "ObjectNode".into()),
    ])];
    let mut push_header = |field: &str, value: &str| {
        headers.push(TelexRecord::new(vec![
            ("header".into(), format!("{ROOT}.{field}")),
            ("kind".into(), "StringLiteral".into()),
            ("value".into(), value.into()),
        ]));
    };
    push_header("protocol", "poem.v1");
    push_header("policy", &expected.policy);
    push_header("role", &expected.role);
    if let Some(id) = expected.interaction_id.as_deref() {
        push_header("interaction", id);
    }
    if let Some(id) = expected.error_id.as_deref() {
        push_header("error", id);
    }
    let body = expected.body.as_ref().map(|records| {
        records
            .iter()
            .map(|Named(record)| {
                TelexRecord::new(vec![
                    ("path".into(), record.path.clone()),
                    ("kind".into(), record.kind.clone()),
                    ("value".into(), record.value.clone()),
                ])
            })
            .collect::<Vec<_>>()
    });
    headers.extend(body.iter().flatten().cloned());
    let message = match (
        expected.policy.as_str(),
        expected.role.as_str(),
        expected.interaction_id.clone(),
        body,
        expected.error_id.clone(),
    ) {
        ("poem.single.v1", "initiation", Some(interaction_id), Some(body), None) => {
            Message::SingleInitiation {
                interaction_id,
                body,
            }
        }
        ("poem.single.v1", "application-response", Some(interaction_id), Some(body), None) => {
            Message::ApplicationResponse {
                interaction_id,
                body,
            }
        }
        ("poem.single.v1", "protocol-error", Some(interaction_id), None, Some(error_id)) => {
            Message::ProtocolError {
                interaction_id,
                error_id,
            }
        }
        ("poem.oneway.v1", "initiation", interaction_id, Some(body), None) => {
            Message::OneWayInitiation {
                interaction_id,
                body,
            }
        }
        _ => panic!(
            "inconsistent logical fixture: {} {}",
            expected.policy, expected.role
        ),
    };
    let encoded = encode_telex_with_projection(
        &headers,
        Some(COMPLETE_AES_PROFILE),
        Some(AEON_DOCUMENT_PROJECTION),
    )
    .expect("encode expected projected Telex");
    (message, encoded)
}

#[test]
fn neighboring_representation_and_metadata_failures_keep_their_categories() {
    let read = String::from_utf8(fixture_bytes("read-request.telex")).expect("valid UTF-8 fixture");
    for (before, after, rejection) in [
        ("profile=aes.complete.v1\n", "", Rejection::Representation),
        (
            "value=welcome",
            r"value=\u{77}elcome",
            Rejection::Representation,
        ),
        ("value=poem.v1", "value=poem.v2", Rejection::Protocol),
        (
            "value=poem.single.v1",
            "value=poem.other.v1",
            Rejection::Policy,
        ),
        ("value=initiation", "value=other", Rejection::Role),
        ("-4611-", "-1611-", Rejection::Correlation),
    ] {
        let altered = read.replace(before, after);
        assert_ne!(altered, read, "mutation must change {before}");
        assert_eq!(
            decode_message(altered.as_bytes()),
            Err(rejection),
            "{before}"
        );
    }
    assert_eq!(
        decode_message(&vec![b'x'; MAX_BODY_BYTES + 1]),
        Err(Rejection::Representation)
    );
}

#[test]
fn invalid_protocol_error_carries_no_validated_initiation_id() {
    let error = String::from_utf8(fixture_bytes("read-invalid-metadata-error.telex"))
        .expect("valid UTF-8 fixture");
    let altered = error.replace("poem.message.invalid-metadata", "poem..message");
    let rejection = decode_message(altered.as_bytes()).expect_err("invalid error ID");
    assert_eq!(rejection, Rejection::Metadata);
    assert_eq!(rejection.interaction_id(), None);
}
