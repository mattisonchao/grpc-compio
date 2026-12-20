//! Trace context in call metadata.

use std::fmt;
use std::sync::Arc;

use crate::metadata::MetadataMap;

/// Carries a distributed trace's context across calls, in their metadata
/// (gRFC A72): a client writes its attempt span's context into each
/// attempt's request metadata, and a server reads it to parent its call
/// span.
///
/// grpc-compio itself only knows `tracing` spans; `grpc-compio-otel`'s
/// `OtelPropagator` implements this for OpenTelemetry, with W3C
/// `traceparent` and gRPC's `grpc-trace-bin`. Set one with
/// [`Endpoint::trace_propagator`](crate::client::Endpoint::trace_propagator)
/// and [`Server::trace_propagator`](crate::server::Server::trace_propagator).
///
/// Both methods run inline on the call's core, so they should only copy
/// headers.
pub trait TracePropagator: Send + Sync + 'static {
    /// Writes the context of `attempt`, a client call attempt's span, into
    /// the attempt's request `metadata`. Runs once per attempt, retries
    /// and hedges included, inside the attempt's span.
    fn inject(&self, attempt: &tracing::Span, metadata: &mut MetadataMap);

    /// Reads the context a server call's request `metadata` carries, and
    /// makes it the parent of `call`, the call's span. Runs once per call,
    /// right after the span is made and before the handler runs.
    fn extract(&self, metadata: &MetadataMap, call: &tracing::Span);
}

/// A propagator as endpoints and servers keep it.
#[derive(Clone)]
pub(crate) struct Propagator(pub(crate) Arc<dyn TracePropagator>);

impl Propagator {
    pub(crate) fn new(propagator: impl TracePropagator) -> Self {
        Propagator(Arc::new(propagator))
    }
}

impl fmt::Debug for Propagator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TracePropagator")
    }
}
