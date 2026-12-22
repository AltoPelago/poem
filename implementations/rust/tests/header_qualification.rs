use aes_telex::{
    AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, encode_telex, encode_telex_with_projection,
    parse_telex, validate_telex,
};
use poem_http_experiment::{Message, Rejection, decode_message};

const INITIATION: &str = include_str!("../../../vectors/http/read-request.telex");
const EXTRA: &str = include_str!("../../../vectors/http/read-extra-metadata.telex");
const MISSING_PROJECTION: &str =
    include_str!("../../../vectors/http/read-missing-projection.telex");
const ID: &str = "574f9552-ccce-4611-a742-5adaed4acb9f";

#[test]
fn ts02_rust_provider_preserves_the_normalized_header_and_body() {
    let parsed = parse_telex(INITIATION).unwrap();
    assert!(parsed.canonical && parsed.profile_explicit && parsed.projection_explicit);
    assert_eq!(parsed.profile, COMPLETE_AES_PROFILE);
    assert_eq!(parsed.projection.as_deref(), Some(AEON_DOCUMENT_PROJECTION));
    assert!(validate_telex(INITIATION, &[]).unwrap().valid);
    assert_eq!(
        encode_telex_with_projection(
            &parsed.records,
            Some(COMPLETE_AES_PROFILE),
            Some(AEON_DOCUMENT_PROJECTION),
        )
        .unwrap(),
        INITIATION,
    );
    let Message::SingleInitiation {
        interaction_id,
        body,
    } = decode_message(INITIATION.as_bytes()).unwrap()
    else {
        panic!("expected a single-response initiation");
    };
    assert_eq!(interaction_id, ID);
    assert_eq!(body.len(), 1);
    assert_eq!(body[0].get("path"), Some("$.key"));
    assert_eq!(body[0].get("value"), Some("welcome"));

    let body_only = encode_telex(&body, Some(COMPLETE_AES_PROFILE)).unwrap();
    assert!(validate_telex(&body_only, &[]).unwrap().valid);
    assert_eq!(
        decode_message(body_only.as_bytes()),
        Err(Rejection::Representation)
    );

    let old_wire = INITIATION.replace("header=$.poem", r#"header=$.["aeon:poem"]"#);
    assert!(validate_telex(&old_wire, &[]).unwrap().valid);
    assert_eq!(
        decode_message(old_wire.as_bytes()),
        Err(Rejection::Metadata)
    );

    let lookalike = INITIATION.replace("header=", "path=");
    assert!(validate_telex(&lookalike, &[]).unwrap().valid);
    assert_eq!(
        decode_message(lookalike.as_bytes()),
        Err(Rejection::Metadata)
    );
}

#[test]
fn ts02_rust_provider_separates_aes_validation_from_poem_admission() {
    assert!(validate_telex(EXTRA, &[]).unwrap().valid);
    assert_eq!(
        decode_message(EXTRA.as_bytes()),
        Err(Rejection::ExtraInitiationMetadata {
            interaction_id: ID.to_owned(),
        })
    );

    assert!(!validate_telex(MISSING_PROJECTION, &[]).unwrap().valid);
    assert_eq!(
        decode_message(MISSING_PROJECTION.as_bytes()),
        Err(Rejection::Representation),
    );

    let (header, body) = INITIATION.split_once("path=$.key").unwrap();
    let duplicate = format!(
        "{header}header=$.poem.role\nkind=StringLiteral\nvalue=initiation\n\npath=$.key{body}"
    );
    let late = format!("{INITIATION}\nheader=$.late\nkind=StringLiteral\nvalue=late\n");
    for malformed in [&duplicate, &late] {
        assert!(!validate_telex(malformed, &[]).unwrap().valid);
        assert_eq!(
            decode_message(malformed.as_bytes()),
            Err(Rejection::Representation)
        );
    }
}
