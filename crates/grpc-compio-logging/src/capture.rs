//! Following calls on both sides as one stream of events, for the loggers.
//!
//! A logger implements [`Recorder`]: it decides whether to log a call and
//! returns a [`CallRecord`] that receives the call's events in order. The
//! client side comes from [`LoggedChannel`] (a wrapper around a channel
//! with a [`CallTap`] on each call), the server side from [`LogSpan`] (the
//! span of a server's [`CallObserver`](grpc_compio::service::CallObserver)).

use std::cell::{Cell, RefCell};
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use grpc_compio::client::{CallTap, ClientStream, GrpcService};
use grpc_compio::metadata::{KeyAndValueRef, MetadataMap};
use grpc_compio::service::{CallInfo, CallSpan};
use grpc_compio::{Code, Request, Status, rt};

/// Which side of a call logs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Client,
    Server,
}

/// One event of a call, in the terms of gRFC A16.
pub(crate) enum Event<'a> {
    /// The request headers. `timeout` is what was left of the deadline
    /// when the call started.
    ClientHeader {
        metadata: &'a MetadataMap,
        authority: Option<&'a str>,
        timeout: Option<Duration>,
        peer: Option<SocketAddr>,
    },
    ServerHeader {
        metadata: &'a MetadataMap,
    },
    ClientMessage(&'a [u8]),
    ServerMessage(&'a [u8]),
    ClientHalfClose,
    /// The end of the call with `status`; `metadata` is the trailers'
    /// (empty when the status was made locally).
    ServerTrailer {
        metadata: &'a MetadataMap,
        status: &'a Status,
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

/// A channel (or any [`GrpcService`]) logging the calls made on it: its
/// request headers, messages both ways, half-close, response headers, and
/// the trailers or the cancellation that ends it.
///
/// Made by [`BinaryLog::channel`](crate::binarylog::BinaryLog::channel) or
/// [`CallLog::channel`](crate::calllog::CallLog::channel). Calls the logger
/// does not pick go straight to the inner service. The client side knows
/// no peer address and no authority: those fields stay empty in its
/// entries.
pub struct LoggedChannel<S> {
    inner: S,
    recorder: Rc<dyn Recorder>,
}

impl<S> LoggedChannel<S> {
    pub(crate) fn new(inner: S, recorder: Rc<dyn Recorder>) -> Self {
        LoggedChannel { inner, recorder }
    }

    /// The wrapped channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }
}

impl<S: Clone> Clone for LoggedChannel<S> {
    fn clone(&self) -> Self {
        LoggedChannel {
            inner: self.inner.clone(),
            recorder: self.recorder.clone(),
        }
    }
}

impl<S: fmt::Debug> fmt::Debug for LoggedChannel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoggedChannel")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S: GrpcService> GrpcService for LoggedChannel<S> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let Some(record) = self.recorder.start(Side::Client, path) else {
            return self.inner.call(path, request, max_response_size).await;
        };
        let timeout = request
            .metadata()
            .get("grpc-timeout")
            .and_then(|v| decode_timeout(v.as_encoded_bytes()));
        record.record(Event::ClientHeader {
            metadata: request.metadata(),
            authority: None,
            timeout,
            peer: None,
        });
        match self.inner.call(path, request, max_response_size).await {
            Ok(stream) => {
                let call = Rc::new(ClientCall {
                    record,
                    trailers: RefCell::new(None),
                });
                stream.tap(ClientTap(call.clone()));
                stream.on_end(move |status| call.end(status));
                Ok(stream)
            }
            Err(status) => {
                record.record(Event::ServerTrailer {
                    metadata: &MetadataMap::new(),
                    status: &status,
                });
                Err(status)
            }
        }
    }
}

/// A logged client call.
struct ClientCall {
    record: Box<dyn CallRecord>,
    /// The trailers, kept until the status comes with the end.
    trailers: RefCell<Option<MetadataMap>>,
}

impl ClientCall {
    fn end(&self, status: &Status) {
        match self.trailers.borrow_mut().take() {
            Some(metadata) => self.record.record(Event::ServerTrailer {
                metadata: &metadata,
                status,
            }),
            // Ended here, with no word from the server.
            None if status.code() == Code::Cancelled => self.record.record(Event::Cancel),
            None => self.record.record(Event::ServerTrailer {
                metadata: &MetadataMap::new(),
                status,
            }),
        }
    }
}

struct ClientTap(Rc<ClientCall>);

impl CallTap for ClientTap {
    fn on_message_sent(&self, message: &[u8]) {
        self.0.record.record(Event::ClientMessage(message));
    }

    fn on_half_close(&self) {
        self.0.record.record(Event::ClientHalfClose);
    }

    fn on_headers(&self, headers: &MetadataMap) {
        self.0
            .record
            .record(Event::ServerHeader { metadata: headers });
    }

    fn on_message_received(&self, message: &[u8]) {
        self.0.record.record(Event::ServerMessage(message));
    }

    fn on_trailers(&self, trailers: &MetadataMap) {
        *self.0.trailers.borrow_mut() = Some(trailers.clone());
    }
}

/// A server call as a logger follows it: the [`CallSpan`] of
/// [`BinaryLog`](crate::binarylog::BinaryLog) and
/// [`CallLog`](crate::calllog::CallLog) as server observers. Calls the
/// logger does not pick have an empty span.
pub struct LogSpan {
    record: Option<Box<dyn CallRecord>>,
    cancelled: Cell<bool>,
}

impl fmt::Debug for LogSpan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogSpan")
            .field("logged", &self.record.is_some())
            .finish_non_exhaustive()
    }
}

impl LogSpan {
    /// Starts following the server call `call` for `recorder`.
    pub(crate) fn start(recorder: &dyn Recorder, call: &CallInfo<'_>) -> LogSpan {
        let record = recorder.start(Side::Server, call.path());
        if let Some(record) = &record {
            let now = rt::now();
            record.record(Event::ClientHeader {
                metadata: call.metadata(),
                authority: call.authority(),
                timeout: call.deadline().map(|d| d.saturating_duration_since(now)),
                peer: call.remote_addr(),
            });
        }
        LogSpan {
            record,
            cancelled: Cell::new(false),
        }
    }

    fn record(&self, event: Event<'_>) {
        if let Some(record) = &self.record {
            record.record(event);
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

    fn on_response_headers(&self, metadata: &MetadataMap) {
        self.record(Event::ServerHeader { metadata });
    }

    fn on_response_message(&self, message: &[u8]) {
        self.record(Event::ServerMessage(message));
    }

    fn on_cancel(&self) {
        self.cancelled.set(true);
        self.record(Event::Cancel);
    }

    fn on_end(self, status: &Status, _elapsed: Duration) {
        if !self.cancelled.get() {
            self.record(Event::ServerTrailer {
                metadata: status.metadata(),
                status,
            });
        }
    }
}

/// A `grpc-timeout` value: up to 8 digits and a unit (`H`, `M`, `S`,
/// `m`, `u` or `n`).
pub(crate) fn decode_timeout(value: &[u8]) -> Option<Duration> {
    let (&unit, digits) = value.split_last()?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(match unit {
        b'H' => Duration::from_secs(n * 3600),
        b'M' => Duration::from_secs(n * 60),
        b'S' => Duration::from_secs(n),
        b'm' => Duration::from_millis(n),
        b'u' => Duration::from_micros(n),
        b'n' => Duration::from_nanos(n),
        _ => return None,
    })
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
    fn timeouts() {
        for (s, d) in [
            ("1H", Duration::from_secs(3600)),
            ("2M", Duration::from_secs(120)),
            ("30S", Duration::from_secs(30)),
            ("100m", Duration::from_millis(100)),
            ("7u", Duration::from_micros(7)),
            ("99999999n", Duration::from_nanos(99_999_999)),
        ] {
            assert_eq!(decode_timeout(s.as_bytes()), Some(d), "{s}");
        }
        for s in ["", "S", "1", "1s", "123456789S", "-1S", "1.5S"] {
            assert_eq!(decode_timeout(s.as_bytes()), None, "{s}");
        }
    }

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
