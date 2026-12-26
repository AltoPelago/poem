//! Protocol v2 adapter for the POEM HTTP and WebSocket binding fixtures.
use aeon_core::{SourcePlane, header_prose::inspect};
use aes_telex::{ClarifierKind, DatatypeDescriptor, GenericArgument, TelexRecord};
use poem_binding2::{
    Application, Binding, MEDIA_TYPE_V2, Rejected, Transport, WEBSOCKET_SUBPROTOCOL_V2,
};
use serde_json::{Value, json};
use std::fmt::Write;

fn generic_argument_json(argument: &GenericArgument) -> Value {
    match argument {
        GenericArgument::Datatype(datatype) => datatype_descriptor_json(datatype),
        GenericArgument::NumberLiteral(value) => {
            json!({"kind": "NumberLiteral", "value": value})
        }
    }
}

fn datatype_descriptor_json(datatype: &DatatypeDescriptor) -> Value {
    json!({
        "datatype": datatype.datatype,
        "generics": datatype.generics.iter().map(generic_argument_json).collect::<Vec<_>>(),
        "clarifiers": datatype.clarifiers.iter().map(|clarifier| json!({
            "kind": match clarifier.kind {
                ClarifierKind::StringLiteral => "StringLiteral",
                ClarifierKind::NumberLiteral => "NumberLiteral",
            },
            "value": clarifier.value,
        })).collect::<Vec<_>>(),
    })
}

fn descriptor(row: &mut Value, descriptor: &DatatypeDescriptor) {
    if let (Some(object), Value::Object(fields)) =
        (row.as_object_mut(), datatype_descriptor_json(descriptor))
    {
        object.extend(fields);
    }
}

// The reference one-way applications use a scalar body. Reject tagged node
// input instead of misrepresenting a tagged head as an indexed node.
fn project(source: &str) -> Result<Vec<TelexRecord>, Rejected> {
    let doc = inspect(source, Default::default());
    doc.aeos_gate().map_err(|_| Rejected::Carrier)?;
    doc.project_document()
        .map_err(|_| Rejected::Carrier)?
        .into_iter()
        .map(|event| {
            if event.tag.is_some() {
                return Err(Rejected::Carrier);
            }
            let key = match event.plane {
                SourcePlane::Body => "path",
                SourcePlane::Header => "header",
            };
            let mut fields = vec![(key.into(), event.address), ("kind".into(), event.kind)];
            if let Some(id) = event.identity {
                fields.push(("identity".into(), id));
            }
            if let Some(value) = event.value {
                fields.push(("value".into(), value));
            }
            Ok(match event.descriptor {
                Some(d) => TelexRecord::with_datatype(fields, d),
                None => TelexRecord::new(fields),
            })
        })
        .collect()
}

fn run(operation: &str, fixture: &Value) -> Result<Value, Rejected> {
    let transport = match fixture["transport"].as_str() {
        Some("http") => Transport::Http,
        Some("websocket") => Transport::WebSocket,
        _ => return Err(Rejected::Binding),
    };
    let version = u8::try_from(fixture["binding"].as_u64().expect("binding")).expect("binding");
    let application = match fixture["application"].as_str() {
        Some("article") => Application::Article,
        Some("fifo") => Application::Fifo,
        _ => return Err(Rejected::Application),
    };
    match operation {
        "receive" => {
            let binding = Binding::select(
                transport,
                version,
                fixture["selected"].as_str().expect("selection"),
            )?;
            let hex = fixture["bytes_hex"].as_str().expect("bytes_hex");
            assert!(hex.len().is_multiple_of(2));
            let bytes: Vec<_> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
                .collect();
            let delivery = binding.receive(&bytes, application)?;
            let mut record = json!({});
            for (key, value) in delivery.fields() {
                record[key] = json!(value);
            }
            if let Some(d) = delivery.datatype() {
                descriptor(&mut record, d);
            }
            Ok(json!({"deliveries":[record]}))
        }
        "encode" => {
            let selected = match transport {
                Transport::Http => MEDIA_TYPE_V2,
                Transport::WebSocket => WEBSOCKET_SUBPROTOCOL_V2,
            };
            let binding = Binding::select(transport, version, selected)?;
            let document = project(fixture["source"].as_str().expect("source"))?;
            let bytes = binding.encode_document(document, Some(application))?;
            let mut hex = String::new();
            for byte in bytes.bytes() {
                write!(hex, "{byte:02x}").expect("write");
            }
            Ok(json!({"bytes_hex":hex}))
        }
        _ => panic!("unknown operation"),
    }
}

fn main() {
    let request: Value = serde_json::from_reader(std::io::stdin()).expect("request");
    assert_eq!(request["protocol"], "cts.protocol.v2");
    assert_eq!(request["lane"], "poem");
    let operation = request["operation"].as_str().expect("operation");
    let (result, errors) = match run(operation, &request["fixture"]) {
        Ok(result) => (result, Vec::new()),
        Err(error) => {
            let code = match error {
                Rejected::Binding => "binding",
                Rejected::Carrier => "carrier",
                Rejected::Envelope(_) => "envelope",
                Rejected::Application => "application",
            };
            let result = if operation == "receive" {
                json!({"deliveries":[]})
            } else {
                Value::Null
            };
            (result, vec![json!({"code":code})])
        }
    };
    println!(
        "{}",
        json!({"protocol":request["protocol"], "case_id":request["case_id"],
        "capability":request["capability"], "ok":errors.is_empty(), "result":result, "errors":errors, "warnings":[]})
    );
}
