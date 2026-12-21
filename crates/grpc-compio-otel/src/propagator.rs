//! Trace context propagation in call metadata: W3C `traceparent` (and
//! `tracestate`) and gRPC's binary `grpc-trace-bin`, for gRFC A72.

use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::service::TracePropagator;
use opentelemetry::Context;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use tracing_opentelemetry::OpenTelemetrySpanExt;

const TRACEPARENT: &str = "traceparent";
const TRACESTATE: &str = "tracestate";
const GRPC_TRACE_BIN: &str = "grpc-trace-bin";

/// Carries OpenTelemetry trace context in call metadata, as gRFC A72 asks:
/// a client sends its attempt span's context, and a server makes its call
/// span a child of the context it receives.
///
/// It reads and writes the OpenTelemetry context of `tracing` spans, so the
/// subscriber needs [`tracing_opentelemetry`]'s layer. Set it on both sides:
/// [`Endpoint::trace_propagator`](grpc_compio::client::Endpoint::trace_propagator)
/// and [`Server::trace_propagator`](grpc_compio::server::Server::trace_propagator).
///
/// By default it sends W3C [`traceparent`] and `tracestate`, as current
/// gRPC releases do; [`grpc_trace_bin`](Self::grpc_trace_bin) adds gRPC's
/// binary header, which older gRPC Java, Go and C++ releases read. On a
/// server it takes `traceparent` when present and `grpc-trace-bin`
/// otherwise, whichever it sends.
///
/// ```
/// use grpc_compio::client::Endpoint;
/// use grpc_compio::server::Server;
/// use grpc_compio_otel::OtelPropagator;
///
/// let endpoint = Endpoint::from_static("http://[::1]:50051")
///     .trace_propagator(OtelPropagator::new().grpc_trace_bin(true));
/// let server = Server::builder().trace_propagator(OtelPropagator::new());
/// ```
///
/// [`traceparent`]: https://www.w3.org/TR/trace-context/
#[derive(Clone, Debug)]
pub struct OtelPropagator {
    w3c: bool,
    binary: bool,
}

impl Default for OtelPropagator {
    fn default() -> Self {
        Self::new()
    }
}

impl OtelPropagator {
    /// A propagator that sends W3C `traceparent` and `tracestate`.
    pub fn new() -> Self {
        OtelPropagator {
            w3c: true,
            binary: false,
        }
    }

    /// Whether to send W3C `traceparent` and `tracestate` (on by default).
    pub fn w3c(mut self, send: bool) -> Self {
        self.w3c = send;
        self
    }

    /// Whether to send gRPC's binary `grpc-trace-bin` too (off by default).
    pub fn grpc_trace_bin(mut self, send: bool) -> Self {
        self.binary = send;
        self
    }
}

impl TracePropagator for OtelPropagator {
    fn inject(&self, attempt: &tracing::Span, metadata: &mut MetadataMap) {
        let cx = attempt.context();
        let span = cx.span();
        let context = span.span_context();
        if !context.is_valid() {
            return;
        }
        if self.w3c {
            if let Ok(value) = MetadataValue::try_from(traceparent(context)) {
                metadata.insert(TRACEPARENT, value);
            } // coverage: unreachable (traceparent is hex and dashes, always a header value)
            let state = context.trace_state().header();
            match MetadataValue::try_from(state) {
                Ok(value) if !value.is_empty() => {
                    metadata.insert(TRACESTATE, value);
                }
                _ => {
                    metadata.remove(TRACESTATE);
                }
            }
        }
        if self.binary {
            metadata.insert_bin(
                GRPC_TRACE_BIN,
                MetadataValue::from_bytes(&grpc_trace_bin(context)),
            );
        }
    }

    fn extract(&self, metadata: &MetadataMap, call: &tracing::Span) {
        let w3c = metadata
            .get(TRACEPARENT)
            .and_then(|v| v.to_str().ok())
            .and_then(|parent| {
                let state = metadata.get(TRACESTATE).and_then(|v| v.to_str().ok());
                parse_traceparent(parent, state)
            });
        let binary = || {
            metadata
                .get_bin(GRPC_TRACE_BIN)
                .and_then(|v| v.to_bytes().ok())
                .and_then(|bytes| parse_grpc_trace_bin(&bytes))
        };
        if let Some(context) = w3c.or_else(binary) {
            // A span already closed, or a subscriber without the
            // OpenTelemetry layer, has no parent to set.
            let _ = call.set_parent(Context::new().with_remote_span_context(context));
        }
    }
}

/// `context` as a version 00 `traceparent`.
fn traceparent(context: &SpanContext) -> String {
    format!(
        "00-{}-{}-{:02x}",
        context.trace_id(),
        context.span_id(),
        context.trace_flags().to_u8()
    )
}

/// Parses a `traceparent` (and its `tracestate`), as the W3C Trace Context
/// recommendation reads it: a version other than 00 may add fields after
/// the flags, and version ff is invalid.
fn parse_traceparent(parent: &str, state: Option<&str>) -> Option<SpanContext> {
    let parent = parent.trim();
    let mut parts = parent.splitn(5, '-');
    let version = parts.next()?;
    let (trace_id, span_id, flags) = (parts.next()?, parts.next()?, parts.next()?);
    let rest = parts.next();
    let hex = |s: &str, len: usize| {
        s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    };
    if !hex(version, 2) || version == "ff" || !hex(trace_id, 32) || !hex(span_id, 16) {
        return None;
    }
    if !hex(flags, 2) || (version == "00" && rest.is_some()) {
        return None;
    }
    let trace_id = TraceId::from_hex(trace_id).ok()?;
    let span_id = SpanId::from_hex(span_id).ok()?;
    let flags = u8::from_str_radix(flags, 16).ok()?;
    let state = state
        .and_then(|state| state.parse::<TraceState>().ok())
        .unwrap_or_default();
    let context = SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::new(flags) & TraceFlags::SAMPLED,
        true,
        state,
    );
    context.is_valid().then_some(context)
}

/// `context` in gRPC's binary trace format: version 0, then field 0 (the
/// trace ID), field 1 (the span ID) and field 2 (the options: bit 0 is
/// "sampled").
fn grpc_trace_bin(context: &SpanContext) -> [u8; 29] {
    let mut out = [0; 29];
    out[1] = 0;
    out[2..18].copy_from_slice(&context.trace_id().to_bytes());
    out[18] = 1;
    out[19..27].copy_from_slice(&context.span_id().to_bytes());
    out[27] = 2;
    out[28] = context.trace_flags().to_u8() & 1;
    out
}

/// Parses gRPC's binary trace format. Fields come in order of their IDs;
/// parsing stops at an ID it doesn't know, keeping what came before.
fn parse_grpc_trace_bin(bytes: &[u8]) -> Option<SpanContext> {
    let (&version, mut rest) = bytes.split_first()?;
    if version != 0 {
        return None;
    }
    let (mut trace_id, mut span_id, mut options) = (None, None, 0);
    while let Some((&field, after)) = rest.split_first() {
        match field {
            0 if after.len() >= 16 => {
                trace_id = Some(TraceId::from_bytes(after[..16].try_into().ok()?));
                rest = &after[16..];
            }
            1 if after.len() >= 8 => {
                span_id = Some(SpanId::from_bytes(after[..8].try_into().ok()?));
                rest = &after[8..];
            }
            2 if !after.is_empty() => {
                options = after[0];
                rest = &after[1..];
            }
            _ => break,
        }
    }
    let flags = match options & 1 {
        0 => TraceFlags::default(),
        _ => TraceFlags::SAMPLED,
    };
    let context = SpanContext::new(trace_id?, span_id?, flags, true, TraceState::default());
    context.is_valid().then_some(context)
}

#[cfg(test)]
mod tests;
