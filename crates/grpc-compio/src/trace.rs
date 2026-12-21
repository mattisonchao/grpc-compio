//! The `tracing` spans of calls, with the span names and attributes of
//! gRFC A72 (see the crate docs, "Tracing").
//!
//! A call's span is made disabled when no subscriber wants it; then the
//! call's start time isn't even read, no attempt span is made, and
//! recording its end does nothing.
//!
//! The `tracing` names are fixed (`grpc.client`, `grpc.client.attempt`,
//! `grpc.server`); A72's names (`Sent.<method>`, `Attempt.<method>`,
//! `Recv.<method>`) are in the `otel.name` field, which
//! `tracing-opentelemetry` takes as the span's name, as it takes
//! `otel.kind` and `otel.status_code`/`otel.status_description` as its kind and
//! status.

use std::fmt;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tracing::Span;
use tracing::field::Empty;
#[cfg(feature = "client")]
use tracing::field::display;

use crate::service::CallType;
use crate::{Code, Status, rt};

/// One call's span, and when the call started (only when the span is
/// enabled). A client call has a span for each attempt too.
pub(crate) struct CallTrace {
    span: Span,
    started: Option<Instant>,
    /// The server call's messages, which its own span records.
    messages: Messages,
    /// The client call's path, for its attempts' names (only when the span
    /// is enabled).
    #[cfg(feature = "client")]
    path: Option<Box<str>>,
    /// The client call's attempts in flight.
    #[cfg(feature = "client")]
    attempts: Vec<Attempt>,
    /// The attempt the call's messages go to: its primary attempt, then the
    /// one it committed to.
    #[cfg(feature = "client")]
    current: Option<u32>,
}

/// One attempt of a client call.
#[cfg(feature = "client")]
struct Attempt {
    number: u32,
    span: Span,
    messages: Messages,
}

/// How many messages a span has seen each way, for A72's `sequence-id`.
#[derive(Default)]
struct Messages {
    sent: u64,
    received: u64,
}

/// A message's sizes, as A72's events report them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MessageSize {
    /// Its size before compression, when known.
    pub(crate) plain: Option<usize>,
    /// Its size on the wire, when it was compressed.
    pub(crate) compressed: Option<usize>,
}

impl MessageSize {
    /// A message of `wire` bytes on the wire, `plain` before compression
    /// (when known); `compressed` says whether it was.
    pub(crate) fn new(plain: Option<usize>, wire: usize, compressed: bool) -> Self {
        match compressed {
            false => MessageSize {
                plain: Some(plain.unwrap_or(wire)),
                compressed: None,
            },
            true => MessageSize {
                plain,
                compressed: Some(wire),
            },
        }
    }
}

impl Messages {
    fn sent(&mut self, span: &Span, size: MessageSize) {
        tracing::debug!(
            parent: span,
            {
                "sequence-id" = self.sent,
                "message-size" = size.plain,
                "message-size-compressed" = size.compressed,
            },
            "Outbound message"
        );
        self.sent += 1;
    }

    fn received(&mut self, span: &Span, size: MessageSize) {
        tracing::debug!(
            parent: span,
            {
                "sequence-id" = self.received,
                "message-size" = size.plain,
                "message-size-compressed" = size.compressed,
            },
            "Inbound message"
        );
        self.received += 1;
    }
}

impl fmt::Debug for CallTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallTrace")
            .field("span", &self.span)
            .finish_non_exhaustive()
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

/// A72's name of a span: `prefix`, then the method's full name with dots
/// (`Sent.package.Service.Method`).
struct A72Name<'a> {
    prefix: &'static str,
    path: &'a str,
}

impl fmt::Display for A72Name<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match split(self.path) {
            (service, "") => write!(f, "{}.{}", self.prefix, service.trim_start_matches('/')),
            (service, method) => write!(f, "{}.{service}.{method}", self.prefix),
        }
    }
}

/// Records `status` as `span`'s gRPC code and OpenTelemetry status: an
/// error, with the status message, unless it is OK (A72 leaves an OK
/// span's status unset).
fn record_status(span: &Span, status: &Status) {
    span.record("grpc.code", tracing::field::debug(status.code()));
    if status.code() != Code::Ok {
        span.record("otel.status_code", "error");
        span.record("otel.status_description", status.message());
    }
}

fn micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

impl CallTrace {
    /// `arrived` is when the call started, if not now.
    fn new(span: Span, arrived: Option<Instant>) -> Self {
        let started = (!span.is_disabled()).then(|| arrived.unwrap_or_else(rt::now));
        CallTrace {
            span,
            started,
            messages: Messages::default(),
            #[cfg(feature = "client")]
            path: None,
            #[cfg(feature = "client")]
            attempts: Vec::new(),
            #[cfg(feature = "client")]
            current: None,
        }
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
                    otel.name = %A72Name { prefix: "Recv", path },
                    otel.kind = "server",
                    rpc.system = "grpc",
                    rpc.service = split(path).0,
                    rpc.method = split(path).1,
                    rpc.call_type = call_type_name(call_type),
                    peer = peer.map(display),
                    grpc.code = Empty,
                    duration_us = Empty,
                    otel.status_code = Empty,
                    otel.status_description = Empty,
                )
            };
        }
        let span = match parent {
            Some(parent) => server_span!(parent: parent,),
            None => server_span!(),
        };
        CallTrace::new(span, arrived)
    }

    /// The span of a client call to `path`. Its target is recorded once
    /// the call's stream is open; each attempt has a span of its own
    /// ([`start_attempt`](Self::start_attempt)).
    #[cfg(feature = "client")]
    pub(crate) fn client(path: &str, call_type: CallType) -> Self {
        let span = tracing::info_span!(
            "grpc.client",
            otel.name = %A72Name { prefix: "Sent", path },
            otel.kind = "client",
            rpc.system = "grpc",
            rpc.service = split(path).0,
            rpc.method = split(path).1,
            rpc.call_type = call_type_name(Some(call_type)),
            target = Empty,
            peer = Empty,
            grpc.code = Empty,
            duration_us = Empty,
            retry_delay_us = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        let mut trace = CallTrace::new(span, None);
        if trace.started.is_some() {
            trace.path = Some(path.into());
        }
        trace
    }

    pub(crate) fn span(&self) -> &Span {
        &self.span
    }

    /// Starts the span of attempt `number` of a client call, the one the
    /// call goes on with until it commits. `previous` attempts came before
    /// it; `transparent` says whether it is a transparent retry. The span
    /// is disabled when the call's is.
    #[cfg(feature = "client")]
    pub(crate) fn start_attempt(&mut self, number: u32, previous: u32, transparent: bool) -> Span {
        let Some(path) = self.path.as_deref() else {
            return Span::none();
        };
        let span = tracing::info_span!(
            parent: &self.span,
            "grpc.client.attempt",
            otel.name = %A72Name { prefix: "Attempt", path },
            otel.kind = "internal",
            "previous-rpc-attempts" = previous,
            "transparent-retry" = transparent,
            peer = Empty,
            grpc.code = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        self.attempts.push(Attempt {
            number,
            span: span.clone(),
            messages: Messages::default(),
        });
        if self.current.is_none() {
            self.current = Some(number);
        }
        span
    }

    /// The call goes on with attempt `number`: its messages go to it.
    #[cfg(feature = "client")]
    pub(crate) fn set_current(&mut self, number: u32) {
        self.current = Some(number);
    }

    #[cfg(feature = "client")]
    fn attempt(&mut self, number: Option<u32>) -> Option<&mut Attempt> {
        let number = number?;
        self.attempts.iter_mut().find(|a| a.number == number)
    }

    /// Attempt `number` reached `peer`.
    #[cfg(feature = "client")]
    pub(crate) fn attempt_peer(&mut self, number: u32, peer: Option<SocketAddr>) {
        if let (Some(attempt), Some(peer)) = (self.attempt(Some(number)), peer) {
            attempt.span.record("peer", display(peer));
        }
    }

    /// Attempt `number` ended with `status`; its span closes.
    #[cfg(feature = "client")]
    pub(crate) fn end_attempt(&mut self, number: u32, status: &Status) {
        let Some(i) = self.attempts.iter().position(|a| a.number == number) else {
            return;
        };
        let attempt = self.attempts.remove(i);
        record_status(&attempt.span, status);
        if self.current == Some(number) {
            self.current = None;
        } // coverage: unreachable (untested: a hedged attempt that ends while another attempt is current (#185))
    }

    /// A message of `size` went out on the call's current attempt (a
    /// client) or the call (a server).
    pub(crate) fn message_sent(&mut self, size: MessageSize) {
        if self.started.is_none() {
            return;
        }
        #[cfg(feature = "client")]
        if self.path.is_some() {
            let current = self.current;
            if let Some(attempt) = self.attempt(current) {
                attempt.messages.sent(&attempt.span, size);
            } // coverage: unreachable (race: a message is sent between attempts of a traced call)
            return;
        }
        self.messages.sent(&self.span, size);
    }

    /// A message of `size` went out on attempt `number`, one other than the
    /// current (a hedged attempt, sent the buffered request).
    #[cfg(feature = "client")]
    pub(crate) fn message_sent_on(&mut self, number: u32, size: MessageSize) {
        if let Some(attempt) = self.attempt(Some(number)) {
            attempt.messages.sent(&attempt.span, size);
        }
    }

    /// A message of `size` arrived, on the call's current attempt (a
    /// client) or the call (a server).
    pub(crate) fn message_received(&mut self, size: MessageSize) {
        if self.started.is_none() {
            return;
        }
        #[cfg(feature = "client")]
        if self.path.is_some() {
            let current = self.current;
            if let Some(attempt) = self.attempt(current) {
                attempt.messages.received(&attempt.span, size);
            } // coverage: unreachable (race: a message is received between attempts of a traced call)
            return;
        }
        self.messages.received(&self.span, size);
    }

    /// Records where a client call went: its target, and the peer of its
    /// current attempt.
    #[cfg(feature = "client")]
    pub(crate) fn connected(&mut self, target: Option<&http::Uri>, peer: Option<SocketAddr>) {
        if self.started.is_none() {
            return;
        }
        if let Some(target) = target {
            self.span.record("target", display(target));
        }
        if let Some(peer) = peer {
            self.span.record("peer", display(peer));
        }
        if let Some(current) = self.current {
            self.attempt_peer(current, peer);
        }
    }

    /// Records the time a client call spent with no attempt in flight
    /// (gRFC A45), before its end.
    #[cfg(feature = "client")]
    pub(crate) fn retry_delay(&self, delay: Duration) {
        if self.started.is_some() && !delay.is_zero() {
            self.span.record("retry_delay_us", micros(delay));
        }
    }

    /// Records the call's final status and how long it took; attempts
    /// still open end with it. Only the first end counts.
    pub(crate) fn end(&mut self, status: &Status) {
        let Some(started) = self.started.take() else {
            return;
        };
        #[cfg(feature = "client")]
        for attempt in std::mem::take(&mut self.attempts) {
            record_status(&attempt.span, status);
        }
        let elapsed = rt::now().saturating_duration_since(started);
        record_status(&self.span, status);
        self.span.record("duration_us", micros(elapsed));
        if status.code() != Code::Ok {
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
mod tests;
