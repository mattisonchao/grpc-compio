//! The `tracing` spans of calls (see the crate docs, "Tracing").
//!
//! A call's span is made disabled when no subscriber wants it; then the
//! call's start time isn't even read, and recording its end does nothing.

use std::fmt;
use std::net::SocketAddr;
use std::time::Instant;

use tracing::Span;
use tracing::field::Empty;
#[cfg(feature = "client")]
use tracing::field::display;

use crate::service::CallType;
use crate::{Status, rt};

/// One call's span, and when the call started (only when the span is
/// enabled).
pub(crate) struct CallTrace {
    span: Span,
    started: Option<Instant>,
}

impl fmt::Debug for CallTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallTrace")
            .field("span", &self.span)
            .finish()
    }
}

/// `CallType` as span fields write it.
fn call_type_name(call_type: Option<CallType>) -> &'static str {
    match call_type {
        Some(CallType::Unary) => "unary",
        Some(CallType::ClientStreaming) => "client_streaming",
        Some(CallType::ServerStreaming) => "server_streaming",
        Some(CallType::BidiStreaming) => "bidi_streaming",
        None => "unknown",
    }
}

/// `/package.Service/Method` as (`package.Service`, `Method`); the whole
/// path and an empty method when it has no such shape.
fn split(path: &str) -> (&str, &str) {
    path.strip_prefix('/')
        .and_then(|rest| rest.rsplit_once('/'))
        .unwrap_or((path, ""))
}

impl CallTrace {
    /// `arrived` is when the call started, if not now.
    fn new(span: Span, arrived: Option<Instant>) -> Self {
        let started = (!span.is_disabled()).then(|| arrived.unwrap_or_else(rt::now));
        CallTrace { span, started }
    }

    /// The span of a server call to `path`. A call handed over from
    /// another core names that core's span (its connection's) as `parent`;
    /// otherwise the span's parent is the current span. Its duration counts
    /// from `arrived`, when the request head arrived (as the deadline).
    #[cfg(feature = "server")]
    pub(crate) fn server(
        path: &str,
        peer: Option<SocketAddr>,
        call_type: Option<CallType>,
        parent: Option<&Span>,
        arrived: Option<Instant>,
    ) -> Self {
        macro_rules! server_span {
            ($($parent:tt)*) => {
                tracing::info_span!(
                    $($parent)*
                    "grpc.server",
                    rpc.service = split(path).0,
                    rpc.method = split(path).1,
                    rpc.call_type = call_type_name(call_type),
                    peer = peer.map(display),
                    grpc.code = Empty,
                    duration_us = Empty,
                )
            };
        }
        let span = match parent {
            Some(parent) => server_span!(parent: parent,),
            None => server_span!(),
        };
        CallTrace::new(span, arrived)
    }

    /// The span of a client call to `path`. Its target and peer are
    /// recorded once the call's stream is open.
    #[cfg(feature = "client")]
    pub(crate) fn client(path: &str, call_type: CallType) -> Self {
        let span = tracing::info_span!(
            "grpc.client",
            rpc.service = split(path).0,
            rpc.method = split(path).1,
            rpc.call_type = call_type_name(Some(call_type)),
            target = Empty,
            peer = Empty,
            grpc.code = Empty,
            duration_us = Empty,
        );
        CallTrace::new(span, None)
    }

    pub(crate) fn span(&self) -> &Span {
        &self.span
    }

    /// Records where a client call went.
    #[cfg(feature = "client")]
    pub(crate) fn connected(&self, target: Option<&http::Uri>, peer: Option<SocketAddr>) {
        if self.started.is_none() {
            return;
        }
        if let Some(target) = target {
            self.span.record("target", display(target));
        }
        if let Some(peer) = peer {
            self.span.record("peer", display(peer));
        }
    }

    /// Records the call's final status and how long it took. Only the
    /// first end counts.
    pub(crate) fn end(&mut self, status: &Status) {
        let Some(started) = self.started.take() else {
            return;
        };
        let elapsed = rt::now().saturating_duration_since(started);
        self.span
            .record("grpc.code", tracing::field::debug(status.code()));
        self.span.record(
            "duration_us",
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
        );
        if status.code() != crate::Code::Ok {
            tracing::debug!(
                parent: &self.span,
                grpc.code = ?status.code(),
                grpc.message = status.message(),
                "call failed"
            );
        }
    }
}

/// A call dropped before its end was recorded (a client call whose caller
/// went away while it was still opening): it ended CANCELLED.
impl Drop for CallTrace {
    fn drop(&mut self) {
        self.end(&Status::cancelled("the call was dropped"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_paths() {
        assert_eq!(split("/pkg.Echo/Say"), ("pkg.Echo", "Say"));
        assert_eq!(split("/x"), ("/x", ""));
        assert_eq!(call_type_name(None), "unknown");
        assert_eq!(
            call_type_name(Some(CallType::BidiStreaming)),
            "bidi_streaming"
        );
    }

    #[cfg(feature = "server")]
    #[test]
    fn disabled_spans_cost_no_clock_read() {
        // No subscriber: the span is disabled and nothing is recorded.
        let mut trace = CallTrace::server("/pkg.Echo/Say", None, None, None, None);
        assert!(trace.span().is_disabled());
        assert!(trace.started.is_none());
        trace.end(&Status::ok(""));
    }
}
