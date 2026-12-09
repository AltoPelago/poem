//! Single-exchange HTTP/1.1 transport for the experimental IPv4 loopback binding.

mod client;
mod server;

pub use client::{
    ClientInputError, OneWayOutcome, ReadOutcome, increment_counter, read_key, send_one_way,
};
pub use server::{
    OneWayServer, Server, listen_mutation_server, listen_one_way_server, listen_read_server,
};

use std::{net::Ipv4Addr, time::Duration};

use http_body_util::BodyExt;
use hyper::{
    HeaderMap, StatusCode,
    body::{Bytes, Incoming},
    header::{CONTENT_ENCODING, CONTENT_TYPE},
};
use tokio::time::Instant;

use crate::{MAX_BODY_BYTES, Rejection};

pub const MEDIA_TYPE: &str = "application/vnd.aeon.poem-experiment+telex";
pub const DEFAULT_DEADLINE: Duration = Duration::from_secs(3);
const HOST: Ipv4Addr = Ipv4Addr::LOCALHOST;
const PATH: &str = "/poem";
const MAX_HEADER_BYTES: usize = 4096;

#[derive(Debug, PartialEq, Eq)]
pub enum Unknown {
    Timeout,
    Transport,
    HttpStatus(StatusCode),
    Rejected(Rejection),
}

fn expired(deadline: Instant) -> bool {
    Instant::now() >= deadline
}

fn has_representation(headers: &HeaderMap) -> bool {
    let mut types = headers.get_all(CONTENT_TYPE).iter();
    types
        .next()
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(MEDIA_TYPE.as_bytes()))
        && types.next().is_none()
        && !headers.contains_key(CONTENT_ENCODING)
}

async fn read_body(mut body: Incoming) -> Result<Bytes, Unknown> {
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| Unknown::Transport)?;
        if let Ok(data) = frame.into_data() {
            if data.len() > MAX_BODY_BYTES - bytes.len() {
                return Err(Unknown::Rejected(Rejection::Representation));
            }
            bytes.extend_from_slice(&data);
        }
    }
    Ok(bytes.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cutoff_is_inclusive() {
        let deadline = Instant::now() + Duration::from_millis(2);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!expired(deadline));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(Instant::now(), deadline);
        assert!(expired(deadline));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(expired(deadline));
    }
}
