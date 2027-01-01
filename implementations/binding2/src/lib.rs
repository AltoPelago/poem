//! Per-route binding qualification. No implicit version discovery or automatic retry.
use aes_telex::{
    AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, TelexRecord,
    film::FilmStream,
    v2::{self, Nodes},
};
#[path = "../../rust/src/envelope.rs"]
mod envelope;
pub use envelope::{MAX_BODY_BYTES, Message, Rejection};
use envelope::{
    MEDIA_TYPE_V1, WEBSOCKET_SUBPROTOCOL_V1, decode_envelope, decode_message, encode_message,
    envelope_records, wire_limits,
};

pub const MEDIA_TYPE_V2: &str = "application/vnd.aeon.poem-experiment.v2+telex";
pub const WEBSOCKET_SUBPROTOCOL_V2: &str = "poem.telex.v2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Http,
    WebSocket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Application {
    Fifo,
    Article,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Rejected {
    Binding,
    Carrier,
    Envelope(Rejection),
    Application,
}
impl From<Rejection> for Rejected {
    fn from(reason: Rejection) -> Self {
        match reason {
            Rejection::Representation => Self::Carrier,
            other => Self::Envelope(other),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Binding {
    transport: Transport,
    version: u8,
}

impl Binding {
    /// HTTP callers must pass one media type and reject any content coding.
    pub fn select(transport: Transport, version: u8, selected: &str) -> Result<Self, Rejected> {
        let accepted = match (transport, version) {
            (Transport::Http, 1) => selected.eq_ignore_ascii_case(MEDIA_TYPE_V1),
            (Transport::Http, 2) => selected.eq_ignore_ascii_case(MEDIA_TYPE_V2),
            (Transport::WebSocket, 1) => selected == WEBSOCKET_SUBPROTOCOL_V1,
            (Transport::WebSocket, 2) => selected == WEBSOCKET_SUBPROTOCOL_V2,
            _ => false,
        };
        if !accepted {
            return Err(Rejected::Binding);
        }
        Ok(Self { transport, version })
    }

    pub fn decode(self, bytes: &[u8]) -> Result<Message, Rejected> {
        if bytes.len() > MAX_BODY_BYTES {
            return Err(Rejected::Carrier);
        }
        let message = if self.version == 1 {
            decode_message(bytes)?
        } else {
            let limits = wire_limits();
            let text = str::from_utf8(bytes).map_err(|_| Rejected::Carrier)?;
            let stream =
                v2::read_telex(text, Nodes::Indexed, &limits).map_err(|_| Rejected::Carrier)?;
            if !stream.profile_explicit
                || stream.profile != COMPLETE_AES_PROFILE
                || !stream.projection_explicit
                || stream.projection.as_deref() != Some(AEON_DOCUMENT_PROJECTION)
                || v2::write_telex(&stream, Nodes::Indexed, &limits)
                    .map_err(|_| Rejected::Carrier)?
                    != text
            {
                return Err(Rejected::Carrier);
            }
            decode_envelope(stream.records)?
        };
        if self.transport == Transport::WebSocket
            && matches!(
                message,
                Message::OneWayInitiation {
                    interaction_id: None,
                    ..
                }
            )
        {
            return Err(Rejected::Envelope(Rejection::Correlation));
        }
        Ok(message)
    }

    pub fn encode(self, message: Message) -> Result<String, Rejected> {
        if let Message::SingleInitiation { body, .. }
        | Message::OneWayInitiation { body, .. }
        | Message::ApplicationResponse { body, .. } = &message
            && body.iter().any(|record| record.contains("header"))
        {
            return Err(Rejected::Envelope(Rejection::Metadata));
        }
        if self.version == 1 {
            let text = encode_message(message)?;
            self.decode(text.as_bytes())?;
            return Ok(text);
        }
        self.encode_document(envelope_records(message)?, None)
    }

    /// Preserve the ordered records and descriptor presence. A one-way service
    /// can require its application contract before releasing the encoded bytes.
    pub fn encode_document(
        self,
        records: Vec<TelexRecord>,
        check: Option<Application>,
    ) -> Result<String, Rejected> {
        if self.version != 2 {
            return Err(Rejected::Binding);
        }
        let stream = FilmStream {
            profile: COMPLETE_AES_PROFILE.into(),
            profile_explicit: true,
            projection: Some(AEON_DOCUMENT_PROJECTION.into()),
            projection_explicit: true,
            records,
        };
        let text = v2::write_telex(&stream, Nodes::Indexed, &wire_limits())
            .map_err(|_| Rejected::Carrier)?;
        match check {
            Some(application) => {
                self.receive(text.as_bytes(), application)?;
            }
            None => {
                self.decode(text.as_bytes())?;
            }
        }
        Ok(text)
    }

    /// Return one eligible record only after validation. Queue admission remains separate.
    pub fn receive(self, bytes: &[u8], application: Application) -> Result<TelexRecord, Rejected> {
        let Message::OneWayInitiation { mut body, .. } = self.decode(bytes)? else {
            return Err(Rejected::Envelope(Rejection::Policy));
        };
        let (path, kind) = match application {
            Application::Fifo => ("$.message", "StringLiteral"),
            Application::Article => ("$.article", "ProseLiteral"),
        };
        let record = body.pop().ok_or(Rejected::Application)?;
        if !body.is_empty()
            || record.get("path") != Some(path)
            || record.get("kind") != Some(kind)
            || !record.contains("value")
        {
            return Err(Rejected::Application);
        }
        Ok(record)
    }
}
