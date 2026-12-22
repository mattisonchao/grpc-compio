use std::cell::Cell;
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message as _;

use grpc_compio::Status;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::service::{CallInfo, CallObserver};

use super::filter::{Filter, Limits};
use super::pb::grpc_log_entry::{EventType, Logger, Payload};
use super::pb::{
    Address, ClientHeader, GrpcLogEntry, Message, Metadata, MetadataEntry, ServerHeader, Trailer,
};
use crate::capture::{self, CallRecord, Event, LogSpan, Recorder, Side};
use crate::emit::{BINARYLOG_TARGET, Entry, Payload as Fields, kind_of};

/// A binary log: logs the calls its [`Filter`] picks as `tracing` events
/// under the `grpc_compio::binarylog` target, each with its encoded
/// `GrpcLogEntry` (see the [module docs](super)).
///
/// Cheap to clone (an `Rc`) and `!Send`: build one per slot.
#[derive(Clone)]
pub struct BinaryLog {
    pub(super) inner: Rc<Inner>,
}

pub(super) struct Inner {
    filter: Filter,
}

impl fmt::Debug for BinaryLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BinaryLog")
            .field("filter", &self.inner.filter)
            .finish()
    }
}

impl BinaryLog {
    /// A log of the calls `filter` picks.
    pub fn new(filter: Filter) -> Self {
        BinaryLog {
            inner: Rc::new(Inner { filter }),
        }
    }

    /// The filter picking the calls logged.
    pub fn filter(&self) -> &Filter {
        &self.inner.filter
    }
}

/// Logs the calls a server serves or a channel makes, as that side sees
/// them: set it with `Server::observer` or `Channel::observer`.
impl CallObserver for BinaryLog {
    type Span = LogSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> LogSpan {
        LogSpan::start(&*self.inner, call)
    }
}

impl Recorder for Inner {
    fn start(&self, side: Side, method: &str) -> Option<Box<dyn CallRecord>> {
        if !tracing::enabled!(target: BINARYLOG_TARGET, tracing::Level::INFO) {
            return None;
        }
        let limits = self.filter.limits(method)?;
        let name = method.strip_prefix('/').unwrap_or(method);
        let (service, short) = name.rsplit_once('/').unwrap_or(("", name));
        Some(Box::new(Call {
            id: capture::next_call_id(),
            sequence: Cell::new(0),
            side,
            logger: match side {
                Side::Client => Logger::Client,
                Side::Server => Logger::Server,
            },
            service: service.into(),
            short: short.into(),
            method: method.to_owned(),
            limits,
        }))
    }
}

/// One logged call: numbers its entries and emits them.
pub(super) struct Call {
    id: u64,
    sequence: Cell<u64>,
    side: Side,
    logger: Logger,
    /// `pkg.Service` and `Method`, for the event's fields.
    service: Box<str>,
    short: Box<str>,
    /// `/pkg.Service/Method`, for the entry.
    method: String,
    limits: Limits,
}

impl CallRecord for Call {
    fn record(&self, event: Event<'_>) {
        let fields = Fields::of(&event, self.limits.header_bytes, self.limits.message_bytes);
        let kind = kind_of(&event);
        let (r#type, payload, truncated, peer) = entry_parts(&self.method, self.limits, event);
        let sequence = self.sequence.get() + 1;
        self.sequence.set(sequence);
        let entry = GrpcLogEntry {
            timestamp: Some(timestamp(SystemTime::now())),
            call_id: self.id,
            sequence_id_within_call: sequence,
            r#type: r#type as i32,
            logger: self.logger as i32,
            payload,
            payload_truncated: truncated,
            peer: peer.map(address),
        };
        let entry_bytes = entry.encode_to_vec();
        Entry {
            call_id: self.id,
            sequence_id: sequence,
            kind,
            side: self.side,
            service_name: &self.service,
            method_name: &self.short,
            payload: fields,
        }
        .emit(Some(&entry_bytes));
    }
}
/// The type, payload, truncation and peer of the entry for `event` of a
/// call to `method`.
fn entry_parts(
    method: &str,
    limits: Limits,
    event: Event<'_>,
) -> (EventType, Option<Payload>, bool, Option<SocketAddr>) {
    match event {
        Event::ClientHeader {
            metadata,
            authority,
            timeout,
            peer,
        } => {
            let (metadata, truncated) = log_metadata(metadata, limits.header_bytes);
            let header = ClientHeader {
                metadata: Some(metadata),
                method_name: method.to_owned(),
                authority: authority.unwrap_or_default().to_owned(),
                timeout: timeout.map(duration),
            };
            (
                EventType::ClientHeader,
                Some(Payload::ClientHeader(header)),
                truncated,
                peer,
            )
        }
        Event::ServerHeader { metadata, peer } => {
            let (metadata, truncated) = log_metadata(metadata, limits.header_bytes);
            let header = ServerHeader {
                metadata: Some(metadata),
            };
            (
                EventType::ServerHeader,
                Some(Payload::ServerHeader(header)),
                truncated,
                peer,
            )
        }
        Event::ClientMessage(message) => {
            let (message, truncated) = log_message(message, limits.message_bytes);
            (
                EventType::ClientMessage,
                Some(Payload::Message(message)),
                truncated,
                None,
            )
        }
        Event::ServerMessage(message) => {
            let (message, truncated) = log_message(message, limits.message_bytes);
            (
                EventType::ServerMessage,
                Some(Payload::Message(message)),
                truncated,
                None,
            )
        }
        Event::ClientHalfClose => (EventType::ClientHalfClose, None, false, None),
        Event::ServerTrailer {
            metadata,
            status,
            peer,
        } => {
            let (trailer, truncated) = log_trailer(metadata, status, limits.header_bytes);
            (
                EventType::ServerTrailer,
                Some(Payload::Trailer(trailer)),
                truncated,
                peer,
            )
        }
        Event::Cancel => (EventType::Cancel, None, false, None),
    }
}

/// `metadata` as the log shows it (see [`capture::metadata_pairs`]).
pub(super) fn log_metadata(metadata: &MetadataMap, limit: usize) -> (Metadata, bool) {
    let (pairs, truncated) = capture::metadata_pairs(metadata, limit);
    let entry = pairs
        .into_iter()
        .map(|pair| MetadataEntry {
            key: pair.key,
            value: pair.value,
        })
        .collect();
    (Metadata { entry }, truncated)
}

/// `message`, its first `limit` bytes kept.
pub(super) fn log_message(message: &[u8], limit: usize) -> (Message, bool) {
    let kept = message.len().min(limit);
    let length = u32::try_from(message.len()).unwrap_or(u32::MAX);
    let logged = Message {
        length,
        data: message[..kept].to_vec(),
    };
    (logged, kept < message.len())
}

pub(super) fn log_trailer(
    metadata: &MetadataMap,
    status: &Status,
    limit: usize,
) -> (Trailer, bool) {
    let (metadata, truncated) = log_metadata(metadata, limit);
    let trailer = Trailer {
        metadata: Some(metadata),
        status_code: status.code() as u32,
        status_message: status.message().to_owned(),
        status_details: status.details().to_vec(),
    };
    (trailer, truncated)
}

pub(super) fn address(peer: SocketAddr) -> Address {
    use super::pb::address::Type;
    let kind = match peer {
        SocketAddr::V4(_) => Type::Ipv4,
        SocketAddr::V6(_) => Type::Ipv6,
    };
    Address {
        r#type: kind as i32,
        // RFC 5952 form for IPv6, without a scope.
        address: peer.ip().to_string(),
        ip_port: u32::from(peer.port()),
    }
}

fn duration(d: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        nanos: d.subsec_nanos() as i32,
    }
}

fn timestamp(t: SystemTime) -> prost_types::Timestamp {
    let since = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    prost_types::Timestamp {
        seconds: i64::try_from(since.as_secs()).unwrap_or(i64::MAX),
        nanos: since.subsec_nanos() as i32,
    }
}
