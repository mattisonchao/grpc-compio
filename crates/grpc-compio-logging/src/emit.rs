//! Log entries as `tracing` events: what an event of a call carries, kept
//! within a rule's limits, and the event that reports it.

use std::net::SocketAddr;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use grpc_compio::{Code, Status};
use serde_json::{Map, Value};

use crate::calllog::EventKind;
use crate::capture::{self, Event, Side};

/// The `tracing` target of call log events.
pub(crate) const CALLLOG_TARGET: &str = "grpc_compio::calllog";
/// The `tracing` target of binary log events.
pub(crate) const BINARYLOG_TARGET: &str = "grpc_compio::binarylog";

/// One logged event of a call.
#[derive(Debug, Clone)]
pub(crate) struct Entry<'a> {
    pub(crate) call_id: u64,
    /// The entry's place among the call's logged entries, from 1.
    pub(crate) sequence_id: u64,
    pub(crate) kind: EventKind,
    pub(crate) side: Side,
    /// `pkg.Service` and `Method`.
    pub(crate) service_name: &'a str,
    pub(crate) method_name: &'a str,
    pub(crate) payload: Payload<'a>,
}

/// What an event carries, within the limits: the fields that apply to its
/// kind are set.
#[derive(Debug, Clone, Default)]
pub(crate) struct Payload<'a> {
    /// The call's authority (client header), and the peer's address: the
    /// client's in a server's client header, the server's in a client's
    /// server header (or Trailers-Only trailer).
    pub(crate) authority: Option<&'a str>,
    pub(crate) peer: Option<SocketAddr>,
    /// Metadata, name and value pairs in order; `-bin` values decoded.
    pub(crate) metadata: Option<Vec<(String, Vec<u8>)>>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) status: Option<&'a Status>,
    /// The message's length, and its bytes up to the limit.
    pub(crate) message_length: Option<usize>,
    pub(crate) message: Option<&'a [u8]>,
    /// Metadata entries or message bytes were left out.
    pub(crate) truncated: bool,
}

impl<'a> Payload<'a> {
    /// What `event` carries, with at most `metadata_limit` bytes of
    /// metadata and `message_limit` bytes of a message.
    pub(crate) fn of(event: &Event<'a>, metadata_limit: usize, message_limit: usize) -> Self {
        let mut payload = Payload::default();
        let mut metadata = |m| {
            let (pairs, cut) = capture::metadata_pairs(m, metadata_limit);
            payload.truncated |= cut;
            Some(pairs.into_iter().map(|p| (p.key, p.value)).collect())
        };
        match *event {
            Event::ClientHeader {
                metadata: m,
                authority,
                timeout,
                peer,
            } => {
                let metadata = metadata(m);
                payload.metadata = metadata;
                payload.timeout = timeout;
                payload.authority = authority;
                payload.peer = peer;
            }
            Event::ServerHeader { metadata: m, peer } => {
                payload.metadata = metadata(m);
                payload.peer = peer;
            }
            Event::ClientMessage(message) | Event::ServerMessage(message) => {
                let kept = message.len().min(message_limit);
                payload.truncated = kept < message.len();
                payload.message_length = Some(message.len());
                payload.message = Some(&message[..kept]);
            }
            Event::ServerTrailer {
                metadata: m,
                status,
                peer,
            } => {
                let metadata = metadata(m);
                payload.metadata = metadata;
                payload.status = Some(status);
                payload.peer = peer;
            }
            Event::ClientHalfClose | Event::Cancel => {}
        }
        payload
    }
}

/// The kind of `event`.
pub(crate) fn kind_of(event: &Event<'_>) -> EventKind {
    match event {
        Event::ClientHeader { .. } => EventKind::ClientHeader,
        Event::ServerHeader { .. } => EventKind::ServerHeader,
        Event::ClientMessage(_) => EventKind::ClientMessage,
        Event::ServerMessage(_) => EventKind::ServerMessage,
        Event::ClientHalfClose => EventKind::ClientHalfClose,
        Event::ServerTrailer { .. } => EventKind::ServerTrailer,
        Event::Cancel => EventKind::Cancel,
    }
}

/// The event's message: its kind in snake case.
fn event_name(kind: EventKind) -> &'static str {
    match kind {
        EventKind::ClientHeader => "client_header",
        EventKind::ServerHeader => "server_header",
        EventKind::ClientMessage => "client_message",
        EventKind::ServerMessage => "server_message",
        EventKind::ClientHalfClose => "client_half_close",
        EventKind::ServerTrailer => "server_trailer",
        EventKind::Cancel => "cancel",
    }
}

/// Metadata as a JSON object, `-bin` values in base64.
fn metadata_json(metadata: &[(String, Vec<u8>)]) -> String {
    let object: Map<String, Value> = metadata
        .iter()
        .map(|(key, value)| {
            let text = match key.ends_with("-bin") {
                true => STANDARD.encode(value),
                false => String::from_utf8_lossy(value).into_owned(),
            };
            (key.clone(), Value::String(text))
        })
        .collect();
    Value::Object(object).to_string()
}

impl Entry<'_> {
    /// Emits the entry as an `INFO` event, under the call log's target or,
    /// with the encoded `GrpcLogEntry`, the binary log's. It goes to the
    /// current span: the call's, which the loggers enter.
    pub(crate) fn emit(&self, grpc_log_entry: Option<&[u8]>) {
        let p = &self.payload;
        let logger = match self.side {
            Side::Client => "CLIENT",
            Side::Server => "SERVER",
        };
        let metadata = p.metadata.as_deref().map(metadata_json);
        let timeout_us = p
            .timeout
            .map(|t| u64::try_from(t.as_micros()).unwrap_or(u64::MAX));
        let status_code = p.status.map(|s| code_name(s.code()));
        let status_message = p.status.map(Status::message);
        let status_details = p
            .status
            .filter(|s| !s.details().is_empty())
            .map(|s| STANDARD.encode(s.details()));
        let message_length = p.message_length.map(|l| l as u64);
        let message_data = p.message.map(|m| STANDARD.encode(m));
        let truncated = p.truncated.then_some(true);
        macro_rules! event {
            ($target:expr $(, $key:ident = $value:expr)*) => {
                tracing::info!(
                    target: $target,
                    {
                        call_id = self.call_id,
                        sequence_id = self.sequence_id,
                        logger,
                        service_name = self.service_name,
                        method_name = self.method_name,
                        authority = p.authority,
                        peer = p.peer.map(tracing::field::display),
                        timeout_us,
                        metadata = metadata.as_deref(),
                        status_code,
                        status_message,
                        status_details = status_details.as_deref(),
                        message_length,
                        message_data = message_data.as_deref(),
                        payload_truncated = truncated,
                        $($key = $value,)*
                    },
                    "{}",
                    event_name(self.kind)
                )
            };
        }
        match grpc_log_entry {
            None => event!(CALLLOG_TARGET),
            Some(entry) => {
                let entry = STANDARD.encode(entry);
                event!(BINARYLOG_TARGET, grpc_log_entry = entry.as_str())
            }
        }
    }
}

/// The name of `code` as gRPC spells it: `OK`, `DEADLINE_EXCEEDED`, ...
pub(crate) fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}
