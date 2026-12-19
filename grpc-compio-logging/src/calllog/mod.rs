//! Call logs (gRPC observability logging): a structured entry for each
//! chosen event of each chosen call, with its payload truncated as the
//! [`Config`] says, handed to a [`LogSink`].
//!
//! ```
//! use std::cell::RefCell;
//! use std::rc::Rc;
//!
//! use grpc_compio::transport::Server;
//! use grpc_compio_logging::calllog::{CallLog, Config, LogEntry, Rule};
//!
//! let config = Config::new()
//!     .server(Rule::all().payloads(1024, 256))
//!     .client(Rule::all());
//! // Any `Fn(LogEntry)` is a sink; here, one line of JSON per entry.
//! let log = CallLog::new(config, |entry: LogEntry| println!("{}", entry.to_json()));
//!
//! let server = Server::builder().observer(log.clone());
//! ```
//!
//! An entry carries the call's id (process-wide, shared with binary logs),
//! its sequence number among the call's logged entries (from 1), the side
//! that logged it, the service and method, and the event's payload: the
//! application's metadata (as in binary logs: not `grpc-*` but
//! `grpc-trace-bin`, nor `content-type`, `user-agent`, `te`), the timeout,
//! the status, or the message and its length.

mod config;

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use grpc_compio::client::GrpcService;
use grpc_compio::service::{CallInfo, CallObserver};
use grpc_compio::{Code, Status};
use serde_json::{Map, Value, json};

pub use self::config::{Config, ConfigError, EventKind, Events, MethodPattern, Rule};
use crate::capture::{self, CallRecord, Event, LogSpan, LoggedChannel, Recorder, Side};

/// Which side of a call logged an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Logger {
    /// The client that made the call.
    Client,
    /// The server that served it.
    Server,
}

impl Logger {
    /// `CLIENT` or `SERVER`.
    pub fn as_str(self) -> &'static str {
        match self {
            Logger::Client => "CLIENT",
            Logger::Server => "SERVER",
        }
    }
}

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

/// Takes the entries of a [`CallLog`], one at a time, in the order the
/// events happened on each call.
///
/// `log` runs inline with the call, on its core: a sink should be quick
/// (buffer, or hand off). Any `Fn(LogEntry)` is a sink.
pub trait LogSink: 'static {
    /// Takes one entry.
    fn log(&self, entry: LogEntry);
}

impl<F: Fn(LogEntry) + 'static> LogSink for F {
    fn log(&self, entry: LogEntry) {
        self(entry);
    }
}

/// A call log: logs the calls and events its [`Config`] picks into its
/// [`LogSink`].
///
/// Use it as a server's observer for the calls the server serves, and
/// wrap channels with [`channel`](CallLog::channel) for the calls made on
/// them. Cheap to clone (an `Rc`) and `!Send`: build one per core.
#[derive(Clone)]
pub struct CallLog {
    inner: Rc<Inner>,
}

struct Inner {
    config: Config,
    sink: Rc<dyn LogSink>,
}

impl fmt::Debug for CallLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallLog")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl CallLog {
    /// A log of the calls `config` picks, handed to `sink`.
    pub fn new(config: Config, sink: impl LogSink) -> Self {
        CallLog {
            inner: Rc::new(Inner {
                config,
                sink: Rc::new(sink),
            }),
        }
    }

    /// The configuration picking the calls and events logged.
    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Wraps `channel` (or any [`GrpcService`]) so the calls made on it
    /// are logged by the client rules.
    pub fn channel<S: GrpcService>(&self, channel: S) -> LoggedChannel<S> {
        LoggedChannel::new(channel, self.inner.clone())
    }
}

/// Logs the calls a server serves, by the server rules.
impl CallObserver for CallLog {
    type Span = LogSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> LogSpan {
        LogSpan::start(&*self.inner, call)
    }
}

impl Recorder for Inner {
    fn start(&self, side: Side, method: &str) -> Option<Box<dyn CallRecord>> {
        let (rule, logger) = match side {
            Side::Client => (self.config.client_rule(method)?, Logger::Client),
            Side::Server => (self.config.server_rule(method)?, Logger::Server),
        };
        let name = method.strip_prefix('/').unwrap_or(method);
        let (service, method) = name.rsplit_once('/').unwrap_or(("", name));
        Some(Box::new(Call {
            sink: self.sink.clone(),
            id: capture::next_call_id(),
            sequence: std::cell::Cell::new(0),
            logger,
            service: service.to_owned(),
            method: method.to_owned(),
            events: rule.events,
            metadata_limit: rule.max_metadata_bytes,
            message_limit: rule.max_message_bytes,
        }))
    }
}

/// One logged call.
struct Call {
    sink: Rc<dyn LogSink>,
    id: u64,
    sequence: std::cell::Cell<u64>,
    logger: Logger,
    service: String,
    method: String,
    events: Events,
    metadata_limit: usize,
    message_limit: usize,
}

impl CallRecord for Call {
    fn record(&self, event: Event<'_>) {
        let kind = kind_of(&event);
        if !self.events.contains(kind) {
            return;
        }
        let mut payload = Payload::default();
        let mut truncated = false;
        let mut authority = None;
        let mut peer = None;
        let mut metadata = |m| {
            let (pairs, cut) = capture::metadata_pairs(m, self.metadata_limit);
            truncated |= cut;
            pairs.into_iter().map(|p| (p.key, p.value)).collect()
        };
        match event {
            Event::ClientHeader {
                metadata: m,
                authority: a,
                timeout,
                peer: p,
            } => {
                payload.metadata = metadata(m);
                payload.timeout = timeout;
                authority = a.map(str::to_owned);
                peer = p;
            }
            Event::ServerHeader { metadata: m } => payload.metadata = metadata(m),
            Event::ClientMessage(message) | Event::ServerMessage(message) => {
                let kept = message.len().min(self.message_limit);
                truncated = kept < message.len();
                payload.message_length = Some(message.len());
                payload.message = Some(message[..kept].to_vec());
            }
            Event::ServerTrailer {
                metadata: m,
                status,
            } => {
                payload.metadata = metadata(m);
                set_status(&mut payload, status);
            }
            Event::ClientHalfClose | Event::Cancel => {}
        }
        let sequence = self.sequence.get() + 1;
        self.sequence.set(sequence);
        self.sink.log(LogEntry {
            call_id: self.id,
            sequence_id: sequence,
            kind,
            logger: self.logger,
            timestamp: SystemTime::now(),
            service_name: self.service.clone(),
            method_name: self.method.clone(),
            authority,
            peer,
            payload,
            payload_truncated: truncated,
        });
    }
}

fn kind_of(event: &Event<'_>) -> EventKind {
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

fn set_status(payload: &mut Payload, status: &Status) {
    payload.status_code = Some(status.code());
    payload.status_message = Some(status.message().to_owned());
    if !status.details().is_empty() {
        payload.status_details = Some(status.details().to_vec());
    }
}

/// The name of `code` as gRPC spells it: `OK`, `DEADLINE_EXCEEDED`, ...
fn code_name(code: Code) -> &'static str {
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

/// `t` as RFC 3339 in UTC, with nanoseconds: `2026-12-18T09:30:00.000000001Z`.
fn rfc3339(t: SystemTime) -> String {
    let since = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs();
    let (days, rest) = (secs / 86_400, secs % 86_400);
    let (year, month, day) = civil_date(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60,
        since.subsec_nanos()
    )
}

/// The proleptic Gregorian date `days` days after 1970-01-01.
fn civil_date(days: u64) -> (u64, u64, u64) {
    // Count from 0000-03-01 in 400-year eras of 146 097 days, so leap
    // days fall at the end of each year.
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use grpc_compio::metadata::{MetadataMap, MetadataValue};

    use super::*;

    #[test]
    fn dates() {
        for (secs, want) in [
            (0, "1970-01-01T00:00:00.000000000Z"),
            (951_782_400, "2000-02-29T00:00:00.000000000Z"),
            (1_766_050_200, "2025-12-18T09:30:00.000000000Z"),
            (4_107_542_399, "2100-02-28T23:59:59.000000000Z"),
            (4_107_542_400, "2100-03-01T00:00:00.000000000Z"),
        ] {
            assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(secs)), want);
        }
        let t = UNIX_EPOCH + Duration::new(1, 5);
        assert_eq!(rfc3339(t), "1970-01-01T00:00:01.000000005Z");
    }

    fn memory() -> (Rc<RefCell<Vec<LogEntry>>>, impl LogSink) {
        let entries = Rc::new(RefCell::new(Vec::new()));
        let sink = {
            let entries = entries.clone();
            move |entry| entries.borrow_mut().push(entry)
        };
        (entries, sink)
    }

    #[test]
    fn events_and_limits_of_a_rule() {
        let (entries, sink) = memory();
        let rule = Rule::all()
            .events(Events::ALL.without(EventKind::ClientHalfClose))
            .payloads(8, 2);
        let log = CallLog::new(Config::new().client(rule), sink);
        assert!(log.inner.start(Side::Server, "/a.B/C").is_none());
        let call = log.inner.start(Side::Client, "/a.B/C").unwrap();
        let mut metadata = MetadataMap::new();
        metadata.insert("x-a", MetadataValue::from_static("1"));
        metadata.insert("x-bb", MetadataValue::from_static("22"));
        call.record(Event::ClientHeader {
            metadata: &metadata,
            authority: None,
            timeout: Some(Duration::from_millis(1500)),
            peer: None,
        });
        call.record(Event::ClientMessage(b"abc"));
        call.record(Event::ClientHalfClose);
        let mut status = Status::with_details(Code::Aborted, "stop", b"\x01".to_vec().into());
        status
            .metadata_mut()
            .insert("x-t", MetadataValue::from_static("t"));
        call.record(Event::ServerTrailer {
            metadata: status.metadata(),
            status: &status,
        });
        let entries = entries.borrow();
        let kinds: Vec<_> = entries.iter().map(|e| e.kind).collect();
        assert_eq!(
            kinds,
            [
                EventKind::ClientHeader,
                EventKind::ClientMessage,
                EventKind::ServerTrailer
            ]
        );
        let seq: Vec<_> = entries.iter().map(|e| e.sequence_id).collect();
        assert_eq!(seq, [1, 2, 3], "only logged entries are numbered");
        let header = &entries[0];
        assert_eq!(
            (header.service_name.as_str(), header.method_name.as_str()),
            ("a.B", "C")
        );
        assert_eq!(header.payload.metadata, [("x-a".into(), b"1".to_vec())]);
        assert!(header.payload_truncated, "x-bb did not fit");
        let message = &entries[1];
        assert_eq!(message.payload.message_length, Some(3));
        assert_eq!(message.payload.message.as_deref(), Some(&b"ab"[..]));
        assert!(message.payload_truncated);
        let trailer = &entries[2];
        assert_eq!(trailer.payload.status_code, Some(Code::Aborted));
        assert!(!trailer.payload_truncated);

        let json = header.to_json();
        assert_eq!(json["type"], "CLIENT_HEADER");
        assert_eq!(json["logger"], "CLIENT");
        assert_eq!(json["serviceName"], "a.B");
        assert_eq!(json["payload"]["metadata"]["x-a"], "1");
        assert_eq!(json["payload"]["timeout"], "1.5s");
        assert_eq!(json["payloadTruncated"], true);
        let json = message.to_json();
        assert_eq!(json["payload"]["message"], "YWI=");
        assert_eq!(json["payload"]["messageLength"], 3);
        let json = trailer.to_json();
        assert_eq!(json["payload"]["statusCode"], "ABORTED");
        assert_eq!(json["payload"]["statusMessage"], "stop");
        assert_eq!(json["payload"]["statusDetails"], "AQ==");
        assert_eq!(json["payload"]["metadata"]["x-t"], "t");
        assert!(json.get("payloadTruncated").is_none());
    }
}
