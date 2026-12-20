use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use grpc_compio::Code;
use serde_json::{Map, Value, json};

use super::config::EventKind;
use super::{LogSink, Logger, code_name, rfc3339};

/// One logged event of a call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LogEntry {
    /// The call's id, unique in the process (never 0).
    pub call_id: u64,
    /// The entry's place among the call's logged entries, from 1.
    pub sequence_id: u64,
    /// The event.
    pub kind: EventKind,
    /// The side that logged it.
    pub logger: Logger,
    /// When it was logged.
    pub timestamp: SystemTime,
    /// `pkg.Service` of the call.
    pub service_name: String,
    /// `Method` of the call.
    pub method_name: String,
    /// The call's authority, on the server's client header.
    pub authority: Option<String>,
    /// The client's address, on the server's client header.
    pub peer: Option<SocketAddr>,
    /// What the event carries.
    pub payload: Payload,
    /// The payload lost metadata entries or message bytes to the limits.
    pub payload_truncated: bool,
}

/// What an event carries: the fields that apply to its kind are set.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Payload {
    /// Metadata (headers and trailers): name and value pairs, in order.
    /// Binary (`-bin`) values are decoded.
    pub metadata: Vec<(String, Vec<u8>)>,
    /// The call's timeout (client header).
    pub timeout: Option<Duration>,
    /// The status code (trailer).
    pub status_code: Option<Code>,
    /// The status message (trailer).
    pub status_message: Option<String>,
    /// The status details, `grpc-status-details-bin` (trailer).
    pub status_details: Option<Vec<u8>>,
    /// The message's length in bytes (messages).
    pub message_length: Option<usize>,
    /// The message's bytes, up to the limit (messages).
    pub message: Option<Vec<u8>>,
}

impl LogEntry {
    /// The entry as JSON, with the field names of gRPC observability
    /// logs: `callId`, `sequenceId`, `type`, `logger`, `timestamp`
    /// (RFC 3339, UTC), `serviceName`, `methodName`, `authority`, `peer`
    /// (`type`, `address`, `ipPort`), `payload` (`metadata` as an object,
    /// `timeout` as seconds like `"1.5s"`, `statusCode` as the code's
    /// name, `statusMessage`, `statusDetails`, `messageLength`, `message`)
    /// and `payloadTruncated`. Bytes (messages, details, binary metadata)
    /// are base64.
    pub fn to_json(&self) -> Value {
        let mut entry = Map::new();
        entry.insert("callId".into(), json!(self.call_id.to_string()));
        entry.insert("sequenceId".into(), json!(self.sequence_id));
        entry.insert("type".into(), json!(self.kind.as_str()));
        entry.insert("logger".into(), json!(self.logger.as_str()));
        entry.insert("timestamp".into(), json!(rfc3339(self.timestamp)));
        entry.insert("serviceName".into(), json!(self.service_name));
        entry.insert("methodName".into(), json!(self.method_name));
        if let Some(authority) = &self.authority {
            entry.insert("authority".into(), json!(authority));
        }
        if let Some(peer) = self.peer {
            let kind = if peer.is_ipv4() { "IPV4" } else { "IPV6" };
            entry.insert(
                "peer".into(),
                json!({"type": kind, "address": peer.ip().to_string(), "ipPort": peer.port()}),
            );
        }
        entry.insert("payload".into(), self.payload.to_json());
        if self.payload_truncated {
            entry.insert("payloadTruncated".into(), json!(true));
        }
        Value::Object(entry)
    }
}

impl Payload {
    fn to_json(&self) -> Value {
        let mut payload = Map::new();
        if !self.metadata.is_empty() {
            let metadata: Map<String, Value> = self
                .metadata
                .iter()
                .map(|(key, value)| {
                    let text = if key.ends_with("-bin") {
                        STANDARD.encode(value)
                    } else {
                        String::from_utf8_lossy(value).into_owned()
                    };
                    (key.clone(), json!(text))
                })
                .collect();
            payload.insert("metadata".into(), Value::Object(metadata));
        }
        if let Some(timeout) = self.timeout {
            payload.insert(
                "timeout".into(),
                json!(format!("{}s", timeout.as_secs_f64())),
            );
        }
        if let Some(code) = self.status_code {
            payload.insert("statusCode".into(), json!(code_name(code)));
        }
        if let Some(message) = &self.status_message {
            payload.insert("statusMessage".into(), json!(message));
        }
        if let Some(details) = &self.status_details {
            payload.insert("statusDetails".into(), json!(STANDARD.encode(details)));
        }
        if let Some(length) = self.message_length {
            payload.insert("messageLength".into(), json!(length));
        }
        if let Some(message) = &self.message {
            payload.insert("message".into(), json!(STANDARD.encode(message)));
        }
        Value::Object(payload)
    }
}

impl<F: Fn(LogEntry) + 'static> LogSink for F {
    fn log(&self, entry: LogEntry) {
        self(entry);
    }
}
