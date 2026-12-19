//! Binary logs (gRFC A16): an entry of the `grpc.binarylog.v1` proto for
//! each event of the calls a filter picks.
//!
//! A [`BinaryLog`] holds a [`Filter`] (the `GRPC_BINARY_LOG_FILTER`
//! syntax) and a [`Sink`]. Use it as a server's observer to log the calls
//! the server serves, and wrap channels with [`BinaryLog::channel`] to log
//! the calls made on them:
//!
//! ```no_run
//! use grpc_compio::client::{Endpoint, Grpc};
//! use grpc_compio::transport::Server;
//! use grpc_compio_logging::binarylog::{BinaryLog, FileSink, Filter};
//!
//! let sink = FileSink::create("/tmp/grpc.binlog").unwrap();
//! let filter = Filter::from_env().unwrap().unwrap_or_default();
//! let log = BinaryLog::new(filter, sink);
//!
//! let server = Server::builder().observer(log.clone());
//! let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
//! let client = Grpc::new(log.channel(channel));
//! ```
//!
//! Each call gets these entries, numbered from 1 by
//! `sequence_id_within_call`, under one `call_id`: the client header (the
//! method, the application's metadata and the timeout; on the server also
//! the authority and the peer), each client message, the half-close, the
//! server header, each server message, and the trailer (the status and the
//! trailers' metadata), or a cancel instead of the trailer when the call
//! is cancelled. Messages are the serialized bytes, uncompressed. Metadata
//! leaves out what gRPC and the transport handle (`grpc-*` but
//! `grpc-trace-bin`, `content-type`, `user-agent`, `te`), and binary
//! (`-bin`) values are logged decoded.

mod filter;
pub mod pb;
mod sink;

use std::cell::Cell;
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use grpc_compio::Status;
use grpc_compio::client::GrpcService;
use grpc_compio::metadata::{KeyAndValueRef, MetadataMap};
use grpc_compio::service::{CallInfo, CallObserver};

pub use self::filter::{FILTER_ENV, Filter, FilterError, Limits};
use self::pb::grpc_log_entry::{EventType, Logger, Payload};
use self::pb::{
    Address, ClientHeader, GrpcLogEntry, Message, Metadata, MetadataEntry, ServerHeader, Trailer,
};
pub use self::sink::{FileSink, ReadError, Sink, read_entries};
use crate::capture::{self, CallRecord, Event, LogSpan, LoggedChannel, Recorder, Side};

/// A binary log: logs the calls its [`Filter`] picks into its [`Sink`].
///
/// Cheap to clone (an `Rc`) and `!Send`: build one per core. To share one
/// file between cores, give each core's log a clone of the same
/// [`FileSink`].
#[derive(Clone)]
pub struct BinaryLog {
    inner: Rc<Inner>,
}

struct Inner {
    filter: Filter,
    sink: Rc<dyn Sink>,
}

impl fmt::Debug for BinaryLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BinaryLog")
            .field("filter", &self.inner.filter)
            .finish_non_exhaustive()
    }
}

impl BinaryLog {
    /// A log of the calls `filter` picks, written to `sink`.
    pub fn new(filter: Filter, sink: impl Sink) -> Self {
        BinaryLog {
            inner: Rc::new(Inner {
                filter,
                sink: Rc::new(sink),
            }),
        }
    }

    /// The filter picking the calls logged.
    pub fn filter(&self) -> &Filter {
        &self.inner.filter
    }

    /// Wraps `channel` (or any [`GrpcService`]) so the calls made on it
    /// are logged, as the client sees them.
    pub fn channel<S: GrpcService>(&self, channel: S) -> LoggedChannel<S> {
        LoggedChannel::new(channel, self.inner.clone())
    }
}

/// Logs the calls a server serves, as the server sees them.
impl CallObserver for BinaryLog {
    type Span = LogSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> LogSpan {
        LogSpan::start(&*self.inner, call)
    }
}

impl Recorder for Inner {
    fn start(&self, side: Side, method: &str) -> Option<Box<dyn CallRecord>> {
        let limits = self.filter.limits(method)?;
        Some(Box::new(Call {
            sink: self.sink.clone(),
            id: capture::next_call_id(),
            sequence: Cell::new(0),
            logger: match side {
                Side::Client => Logger::Client,
                Side::Server => Logger::Server,
            },
            method: method.to_owned(),
            limits,
        }))
    }
}

/// One logged call: numbers its entries and writes them.
struct Call {
    sink: Rc<dyn Sink>,
    id: u64,
    sequence: Cell<u64>,
    logger: Logger,
    method: String,
    limits: Limits,
}

impl CallRecord for Call {
    fn record(&self, event: Event<'_>) {
        let (kind, payload, truncated, peer) = entry_parts(&self.method, self.limits, event);
        let sequence = self.sequence.get() + 1;
        self.sequence.set(sequence);
        self.sink.write(GrpcLogEntry {
            timestamp: Some(timestamp(SystemTime::now())),
            call_id: self.id,
            sequence_id_within_call: sequence,
            r#type: kind as i32,
            logger: self.logger as i32,
            payload,
            payload_truncated: truncated,
            peer: peer.map(address),
        });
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
        Event::ServerHeader { metadata } => {
            let (metadata, truncated) = log_metadata(metadata, limits.header_bytes);
            let header = ServerHeader {
                metadata: Some(metadata),
            };
            (
                EventType::ServerHeader,
                Some(Payload::ServerHeader(header)),
                truncated,
                None,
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
        Event::ServerTrailer { metadata, status } => {
            let (trailer, truncated) = log_trailer(metadata, status, limits.header_bytes);
            (
                EventType::ServerTrailer,
                Some(Payload::Trailer(trailer)),
                truncated,
                None,
            )
        }
        Event::Cancel => (EventType::Cancel, None, false, None),
    }
}

/// The application's entries of `metadata`, in order while they fit in
/// `limit` bytes (key and value lengths); `grpc-trace-bin` always, without
/// counting. True when an entry was left out for the limit.
fn log_metadata(metadata: &MetadataMap, limit: usize) -> (Metadata, bool) {
    let mut left = limit;
    let mut truncated = false;
    let mut entry = Vec::new();
    for pair in metadata.iter() {
        let (key, value) = match pair {
            KeyAndValueRef::Ascii(key, value) => (key.as_str(), value.as_encoded_bytes().to_vec()),
            KeyAndValueRef::Binary(key, value) => (
                key.as_str(),
                value
                    .to_bytes()
                    .map_or_else(|_| value.as_encoded_bytes().to_vec(), |v| v.to_vec()),
            ),
        };
        if !capture::is_application_key(key) {
            continue;
        }
        if key != "grpc-trace-bin" {
            let size = key.len() + value.len();
            if truncated || size > left {
                truncated = true;
                continue;
            }
            left -= size;
        }
        entry.push(MetadataEntry {
            key: key.to_owned(),
            value,
        });
    }
    (Metadata { entry }, truncated)
}

/// `message`, its first `limit` bytes kept.
fn log_message(message: &[u8], limit: usize) -> (Message, bool) {
    let kept = message.len().min(limit);
    let length = u32::try_from(message.len()).unwrap_or(u32::MAX);
    let logged = Message {
        length,
        data: message[..kept].to_vec(),
    };
    (logged, kept < message.len())
}

fn log_trailer(metadata: &MetadataMap, status: &Status, limit: usize) -> (Trailer, bool) {
    let (metadata, truncated) = log_metadata(metadata, limit);
    let trailer = Trailer {
        metadata: Some(metadata),
        status_code: status.code() as u32,
        status_message: status.message().to_owned(),
        status_details: status.details().to_vec(),
    };
    (trailer, truncated)
}

fn address(peer: SocketAddr) -> Address {
    use self::pb::address::Type;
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

#[cfg(test)]
mod tests {
    use grpc_compio::Code;
    use grpc_compio::metadata::MetadataValue;

    use super::*;

    fn metadata(pairs: &[(&'static str, &'static str)]) -> MetadataMap {
        let mut map = MetadataMap::new();
        for (k, v) in pairs {
            map.append(*k, MetadataValue::from_static(v));
        }
        map
    }

    fn keys(m: &Metadata) -> Vec<&str> {
        m.entry.iter().map(|e| e.key.as_str()).collect()
    }

    #[test]
    fn metadata_leaves_out_grpc_and_transport_keys() {
        let mut map = metadata(&[
            ("x-a", "1"),
            ("grpc-timeout", "1S"),
            ("content-type", "application/grpc"),
            ("user-agent", "me"),
            ("te", "trailers"),
            ("x-b", "2"),
        ]);
        map.insert_bin("x-c-bin", MetadataValue::from_bytes(b"\x00\x01"));
        let (logged, truncated) = log_metadata(&map, usize::MAX);
        assert!(!truncated);
        assert_eq!(keys(&logged), ["x-a", "x-b", "x-c-bin"]);
        assert_eq!(logged.entry[2].value, b"\x00\x01", "binary values decoded");
    }

    #[test]
    fn metadata_limit_keeps_what_fits_in_order() {
        let mut map = metadata(&[("x-a", "1234"), ("x-b", "12"), ("x-c", "1")]);
        map.insert_bin("grpc-trace-bin", MetadataValue::from_bytes(b"trace"));
        // x-a is 7 bytes, x-b 5, x-c 4.
        let (logged, truncated) = log_metadata(&map, 12);
        assert_eq!(keys(&logged), ["x-a", "x-b", "grpc-trace-bin"]);
        assert!(truncated);
        let (logged, truncated) = log_metadata(&map, 16);
        assert_eq!(keys(&logged), ["x-a", "x-b", "x-c", "grpc-trace-bin"]);
        assert!(!truncated);
        let (logged, truncated) = log_metadata(&map, 0);
        assert_eq!(keys(&logged), ["grpc-trace-bin"]);
        assert!(truncated);
        // Once one is left out, later ones are too, even if they'd fit.
        let (logged, truncated) = log_metadata(&map, 4);
        assert_eq!(keys(&logged), ["grpc-trace-bin"]);
        assert!(truncated);
    }

    #[test]
    fn message_limit() {
        let (m, t) = log_message(b"hello", usize::MAX);
        assert_eq!((m.length, m.data.as_slice(), t), (5, &b"hello"[..], false));
        let (m, t) = log_message(b"hello", 2);
        assert_eq!((m.length, m.data.as_slice(), t), (5, &b"he"[..], true));
        let (m, t) = log_message(b"hello", 0);
        assert_eq!((m.length, m.data.as_slice(), t), (5, &b""[..], true));
        let (m, t) = log_message(b"", 0);
        assert_eq!((m.length, t), (0, false));
    }

    #[test]
    fn trailer_has_the_status() {
        let mut status = Status::with_details(Code::NotFound, "gone", b"details".to_vec().into());
        status
            .metadata_mut()
            .insert("x-t", MetadataValue::from_static("v"));
        let (trailer, truncated) = log_trailer(status.metadata(), &status, usize::MAX);
        assert!(!truncated);
        assert_eq!(trailer.status_code, 5);
        assert_eq!(trailer.status_message, "gone");
        assert_eq!(trailer.status_details, b"details");
        assert_eq!(keys(trailer.metadata.as_ref().unwrap()), ["x-t"]);
    }

    #[test]
    fn addresses() {
        let v4 = address("10.0.0.1:80".parse().unwrap());
        assert_eq!(v4.r#type, pb::address::Type::Ipv4 as i32);
        assert_eq!((v4.address.as_str(), v4.ip_port), ("10.0.0.1", 80));
        let v6 = address("[2001:db8:0:0:0:0:0:1]:443".parse().unwrap());
        assert_eq!(v6.r#type, pb::address::Type::Ipv6 as i32);
        assert_eq!((v6.address.as_str(), v6.ip_port), ("2001:db8::1", 443));
    }

    #[test]
    fn records_number_their_entries() {
        #[derive(Default)]
        struct Memory(std::cell::RefCell<Vec<GrpcLogEntry>>);
        impl Sink for Memory {
            fn write(&self, entry: GrpcLogEntry) {
                self.0.borrow_mut().push(entry);
            }
        }
        let memory = Rc::new(Memory::default());
        let log = BinaryLog::new("a.B/*{h:0;m:1}".parse().unwrap(), memory.clone());
        assert!(log.inner.start(Side::Client, "/x.Y/Z").is_none());
        let call = log.inner.start(Side::Client, "/a.B/C").unwrap();
        let md = metadata(&[("x-a", "1")]);
        call.record(Event::ClientHeader {
            metadata: &md,
            authority: None,
            timeout: Some(Duration::from_millis(1500)),
            peer: None,
        });
        call.record(Event::ClientMessage(b"ab"));
        call.record(Event::ClientHalfClose);
        call.record(Event::Cancel);
        let entries = memory.0.borrow();
        let seq: Vec<_> = entries.iter().map(|e| e.sequence_id_within_call).collect();
        assert_eq!(seq, [1, 2, 3, 4]);
        assert!(entries.iter().all(|e| e.call_id == entries[0].call_id));
        assert!(entries.iter().all(|e| e.logger == Logger::Client as i32));
        let Some(Payload::ClientHeader(header)) = &entries[0].payload else {
            panic!("{:?}", entries[0]);
        };
        assert_eq!(header.method_name, "/a.B/C");
        assert_eq!(
            header.timeout,
            Some(prost_types::Duration {
                seconds: 1,
                nanos: 500_000_000
            })
        );
        assert!(entries[0].payload_truncated, "no header bytes allowed");
        assert!(entries[1].payload_truncated, "one message byte allowed");
        assert_eq!(entries[3].r#type, EventType::Cancel as i32);
    }
}
