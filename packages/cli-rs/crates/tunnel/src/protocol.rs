use serde::{Deserialize, Serialize};

use crate::Error;

pub(crate) const MAX_CONNECTIONS: usize = 256;
pub(crate) const MAX_PAYLOAD: usize = 32768;
pub(crate) const CHANNEL_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const INCOMING_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const OUTGOING_BYTES: usize = 1024 * 1024;
pub(crate) const USER_AGENT: &str = "opentunnel-sdk/0.6.1";

#[derive(Serialize)]
pub(crate) struct ClientInfo {
    pub(crate) version: &'static str,
    pub(crate) max_conns: usize,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum ClientControl {
    Attach { token: String, transport: &'static str, routes: Vec<String>, client: ClientInfo },
    Ping { time_sent: i64 },
    Pong { time_sent: f64 },
    End { conn: u32 },
    Reset { conn: u32, code: &'static str },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum ServerControl {
    Attached { session: String, routes: Vec<String>, heartbeat_ms: f64, idle_timeout_ms: f64 },
    AttachError { code: String },
    Ping { time_sent: f64 },
    Pong { time_sent: f64 },
    Drain { reason: String },
    Open { conn: u32, peer: String, sni: String, alpn: String },
    End { conn: u32 },
    Reset { conn: u32, code: String },
}

pub(crate) fn label(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && name.as_bytes().last().is_some_and(u8::is_ascii_alphanumeric)
        && name.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

pub(crate) fn validate_route(name: &str) -> Result<(), Error> {
    if name == "@" || label(name) {
        return Ok(());
    }
    Err(Error::Invalid("Invalid tunnel route name".into()))
}

pub(crate) fn validate_hostname(hostname: &str) -> Result<(), Error> {
    if hostname.len() <= 253 && hostname.split('.').all(label) {
        return Ok(());
    }
    Err(Error::Invalid("Invalid tunnel hostname".into()))
}

pub(crate) fn route_for_sni(sni: &str, hostname: &str) -> Option<String> {
    let (sni, hostname) = (sni.to_ascii_lowercase(), hostname.to_ascii_lowercase());
    if sni == hostname {
        return Some("@".into());
    }
    let route = sni.strip_suffix(&format!(".{hostname}"))?;
    label(route).then(|| route.to_owned())
}

#[derive(Clone)]
pub(crate) struct Target {
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl Target {
    pub(crate) fn parse(text: &str) -> Result<Self, Error> {
        let invalid = || Error::Invalid("Invalid tunnel target: use host:port".into());
        let (host, port) = text.rsplit_once(':').ok_or_else(invalid)?;
        if port.is_empty() || port.len() > 5 || !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }
        let host = if host.starts_with('[') {
            host.strip_prefix('[').and_then(|s| s.strip_suffix(']')).ok_or_else(invalid)?
        } else {
            host
        };
        if host.is_empty() || !host.bytes().all(|byte| byte.is_ascii_alphanumeric() || b".-:_".contains(&byte)) {
            return Err(invalid());
        }
        let port = port.parse::<u16>().ok().filter(|port| *port > 0).ok_or_else(invalid)?;
        Ok(Self { host: host.into(), port })
    }
}

pub(crate) fn data_frame(conn: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&conn.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}
