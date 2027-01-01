use aes_telex::TelexRecord;
use poem_binding2::{
    Application, Binding, MAX_BODY_BYTES, MEDIA_TYPE_V2, Message, Rejected, Rejection, Transport,
    WEBSOCKET_SUBPROTOCOL_V2,
};

const ID: &str = "574f9552-ccce-4611-a742-5adaed4acb9f";

fn http() -> Binding {
    Binding::select(Transport::Http, 2, MEDIA_TYPE_V2).unwrap()
}

fn ws() -> Binding {
    Binding::select(Transport::WebSocket, 2, WEBSOCKET_SUBPROTOCOL_V2).unwrap()
}

fn article(value: &str) -> TelexRecord {
    TelexRecord::new(vec![
        ("path".into(), "$.article".into()),
        ("kind".into(), "ProseLiteral".into()),
        ("value".into(), value.into()),
    ])
}

fn initiation(record: TelexRecord) -> Message {
    Message::OneWayInitiation {
        interaction_id: None,
        body: vec![record],
    }
}

#[test]
fn exact_binding_and_websocket_correlation() {
    assert!(matches!(
        Binding::select(
            Transport::Http,
            2,
            &format!("{MEDIA_TYPE_V2}; charset=utf-8")
        ),
        Err(Rejected::Binding)
    ));
    assert!(matches!(
        Binding::select(
            Transport::WebSocket,
            2,
            &WEBSOCKET_SUBPROTOCOL_V2.to_uppercase()
        ),
        Err(Rejected::Binding)
    ));
    let wire = http().encode(initiation(article("one\n  two  "))).unwrap();
    assert_eq!(
        ws().decode(wire.as_bytes()),
        Err(Rejected::Envelope(Rejection::Correlation))
    );
    assert_eq!(
        http()
            .receive(wire.as_bytes(), Application::Article)
            .unwrap(),
        article("one\n  two  ")
    );
    assert_eq!(
        http().receive(wire.as_bytes(), Application::Fifo),
        Err(Rejected::Application)
    );
}

#[test]
fn one_way_applications_reject_single_response_and_terminals() {
    for route in [http(), ws()] {
        for message in [
            Message::SingleInitiation {
                interaction_id: ID.into(),
                body: vec![article("hello")],
            },
            Message::ApplicationResponse {
                interaction_id: ID.into(),
                body: vec![article("hello")],
            },
            Message::ProtocolError {
                interaction_id: ID.into(),
                error_id: "service.invalid".into(),
            },
        ] {
            let wire = route.encode(message.clone()).unwrap();
            assert_eq!(route.decode(wire.as_bytes()).unwrap(), message);
            assert_eq!(
                route.receive(wire.as_bytes(), Application::Article),
                Err(Rejected::Envelope(Rejection::Policy))
            );
        }
    }
}

#[test]
fn invalid_carrier_or_metadata_cannot_be_delivered() {
    let wire = http().encode(initiation(article("hello"))).unwrap();
    assert_eq!(
        http().decode(wire.replace('\n', "\r\n").as_bytes()),
        Err(Rejected::Carrier)
    );
    assert_eq!(
        http().decode(&[0; MAX_BODY_BYTES + 1]),
        Err(Rejected::Carrier)
    );
    assert_eq!(
        http().encode(initiation(article("  bad"))),
        Err(Rejected::Carrier)
    );
    let header = TelexRecord::new(vec![
        ("header".into(), "$.poem.interaction".into()),
        ("kind".into(), "StringLiteral".into()),
        ("value".into(), ID.into()),
    ]);
    assert_eq!(
        http().encode(initiation(header)),
        Err(Rejected::Envelope(Rejection::Metadata))
    );
}

#[test]
fn datatype_presence_survives_interchange() {
    let mut fields = article("Hello").fields().to_vec();
    fields.push(("datatype".into(), "prose".into()));
    let record = TelexRecord::new(fields);
    let wire = http().encode(initiation(record.clone())).unwrap();
    let delivery = http()
        .receive(wire.as_bytes(), Application::Article)
        .unwrap();
    assert_eq!(delivery.datatype(), record.datatype());
    assert_eq!(delivery.get("value"), Some("Hello"));
}
