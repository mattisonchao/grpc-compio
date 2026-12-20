//! Following calls on both sides as one stream of events, for the loggers.
//!
//! A logger implements [`Recorder`]: it decides whether to log a call and
//! returns a [`CallRecord`] that receives the call's events in order. Both
//! sides come from [`LogSpan`], the span of the loggers'
//! [`CallObserver`](grpc_compio::service::CallObserver), set on a server or
//! on a channel.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use grpc_compio::metadata::{KeyAndValueRef, MetadataMap};
use grpc_compio::service::{CallInfo, CallSpan};
use grpc_compio::{Code, Status, rt};

/// Which side of a call logs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Client,
    Server,
}

/// One event of a call, in the terms of gRFC A16.
#[derive(Clone, Copy)]
pub(crate) enum Event<'a> {
    /// The request headers. `timeout` is what was left of the deadline
    /// when the call started.
    ClientHeader {
        metadata: &'a MetadataMap,
        authority: Option<&'a str>,
        timeout: Option<Duration>,
        peer: Option<SocketAddr>,
    },
    /// The response headers. `peer` is the server's address, on a client
    /// (a server's entries have their peer in the `ClientHeader`).
    ServerHeader {
        metadata: &'a MetadataMap,
        peer: Option<SocketAddr>,
    },
    ClientMessage(&'a [u8]),
    ServerMessage(&'a [u8]),
    ClientHalfClose,
    /// The end of the call with `status`; `metadata` is the trailers'
    /// (empty when the status was made locally).
    ServerTrailer {
        metadata: &'a MetadataMap,
        status: &'a Status,
        /// The server's address, on a client whose call ended
        /// Trailers-Only: it had no `ServerHeader` to carry it.
        peer: Option<SocketAddr>,
    },
    Cancel,
}

/// A logger: picks the calls to log.
pub(crate) trait Recorder: 'static {
    /// The record of a call to `method` (`/pkg.Service/Method`) seen from
    /// `side`, or `None` when it isn't logged.
    fn start(&self, side: Side, method: &str) -> Option<Box<dyn CallRecord>>;
}

/// One logged call: receives its events in order.
pub(crate) trait CallRecord {
    fn record(&self, event: Event<'_>);
}

/// A process-wide call id: unique, never 0.
pub(crate) fn next_call_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// A call as a logger follows it, on a server or a client: the
/// [`CallSpan`] of [`BinaryLog`](crate::binarylog::BinaryLog) and
/// [`CallLog`](crate::calllog::CallLog) as observers. Calls the logger does
/// not pick have an empty span.
pub struct LogSpan {
    record: Option<Box<dyn CallRecord>>,
    /// The span current when the call started (its `grpc.server` or
    /// `grpc.client` span): its events go there, wherever they happen.
    span: tracing::Span,
    side: Side,
    cancelled: Cell<bool>,
    /// A client call's trailers, kept until the status comes with the end.
    trailers: RefCell<Option<MetadataMap>>,
    /// The server of a client call's latest attempt.
    peer: Cell<Option<SocketAddr>>,
    /// A client call had response headers, which carried its peer.
    headers_seen: Cell<bool>,
}

impl fmt::Debug for LogSpan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogSpan")
            .field("logged", &self.record.is_some())
            .finish_non_exhaustive()
    }
}

impl LogSpan {
    /// Starts following `call`, on the side it is on, for `recorder`.
    /// A client call has no peer yet, so its `ClientHeader` has none; its
    /// `ServerHeader` (or Trailers-Only trailer) has the server of the
    /// attempt that answered, as gRPC C++ logs it.
    pub(crate) fn start(recorder: &dyn Recorder, call: &CallInfo<'_>) -> LogSpan {
        let side = if call.is_client() {
            Side::Client
        } else {
            Side::Server
        };
        let record = recorder.start(side, call.path());
        let span = match record {
            Some(_) => tracing::Span::current(),
            None => tracing::Span::none(),
        };
        if let Some(record) = &record {
            let now = rt::now();
            let _in = span.enter();
            record.record(Event::ClientHeader {
                metadata: call.metadata(),
                authority: call.authority(),
                timeout: call.deadline().map(|d| d.saturating_duration_since(now)),
                peer: call.remote_addr(),
            });
        }
        LogSpan {
            record,
            span,
            side,
            cancelled: Cell::new(false),
            trailers: RefCell::new(None),
            peer: Cell::new(None),
            headers_seen: Cell::new(false),
        }
    }

    fn record(&self, event: Event<'_>) {
        if let Some(record) = &self.record {
            self.span.in_scope(|| record.record(event));
        }
    }
}

impl CallSpan for LogSpan {
    fn on_request_message(&self, message: &[u8]) {
        self.record(Event::ClientMessage(message));
    }

    fn on_request_end(&self) {
        self.record(Event::ClientHalfClose);
    }

    fn on_remote_addr(&self, addr: SocketAddr) {
        self.peer.set(Some(addr));
    }

    fn on_response_headers(&self, metadata: &MetadataMap) {
        self.headers_seen.set(true);
        self.record(Event::ServerHeader {
            metadata,
            peer: self.peer.get(),
        });
    }

    fn on_response_message(&self, message: &[u8]) {
        self.record(Event::ServerMessage(message));
    }

    fn on_response_trailers(&self, trailers: &MetadataMap) {
        if self.record.is_some() {
            *self.trailers.borrow_mut() = Some(trailers.clone());
        }
    }

    fn on_cancel(&self) {
        self.cancelled.set(true);
        self.record(Event::Cancel);
    }

    fn on_end(self, status: &Status, _elapsed: Duration) {
        if self.cancelled.get() {
            return;
        }
        match self.side {
            Side::Server => self.record(Event::ServerTrailer {
                metadata: status.metadata(),
                status,
                peer: None,
            }),
            Side::Client => match self.trailers.borrow_mut().take() {
                Some(metadata) => self.record(Event::ServerTrailer {
                    metadata: &metadata,
                    status,
                    peer: self.peer.get().filter(|_| !self.headers_seen.get()),
                }),
                // Ended here, with no word from the server.
                None if status.code() == Code::Cancelled => self.record(Event::Cancel),
                None => self.record(Event::ServerTrailer {
                    metadata: &MetadataMap::new(),
                    status,
                    peer: None,
                }),
            },
        }
    }
}

/// Whether a metadata key is the application's, so a log shows it: not
/// one gRPC or the transport handles (`grpc-*` but `grpc-trace-bin`,
/// `content-type`, `user-agent`, `te`, `lb-token`), as gRFC A16 has it.
pub(crate) fn is_application_key(key: &str) -> bool {
    if key == "grpc-trace-bin" {
        return true;
    }
    !(key.starts_with("grpc-")
        || key.starts_with(':')
        || matches!(
            key,
            "content-type" | "content-encoding" | "user-agent" | "te" | "lb-token"
        ))
}

/// A metadata entry a log shows: binary values decoded.
pub(crate) struct Pair {
    pub(crate) key: String,
    pub(crate) value: Vec<u8>,
}

/// The application's entries of `metadata` (see [`is_application_key`]),
/// in order while they fit in `limit` bytes (key and value lengths), and
/// `grpc-trace-bin` always, without counting. True when an entry was left
/// out for the limit; once one is, every later one is too.
pub(crate) fn metadata_pairs(metadata: &MetadataMap, limit: usize) -> (Vec<Pair>, bool) {
    let mut left = limit;
    let mut truncated = false;
    let mut pairs = Vec::new();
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
        if !is_application_key(key) {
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
        pairs.push(Pair {
            key: key.to_owned(),
            value,
        });
    }
    (pairs, truncated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn application_keys() {
        for k in ["x-user", "authorization", "grpc-trace-bin", "trace-bin"] {
            assert!(is_application_key(k), "{k}");
        }
        for k in [
            "grpc-timeout",
            "grpc-encoding",
            "grpc-status",
            "grpc-message",
            "content-type",
            "user-agent",
            "te",
            "lb-token",
        ] {
            assert!(!is_application_key(k), "{k}");
        }
    }
}
