//! A server's `Debug` output with a trace propagator set.

use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::Server;
use grpc_compio::service::TracePropagator;

/// Propagates nothing.
struct Nothing;

impl TracePropagator for Nothing {
    fn inject(&self, _attempt: &tracing::Span, _metadata: &mut MetadataMap) {}

    fn extract(&self, _metadata: &MetadataMap, _call: &tracing::Span) {}
}

/// The propagator shows as `TracePropagator`, not as its contents.
#[test]
fn a_servers_propagator_debugs_as_its_trait() {
    let server = Server::builder().trace_propagator(Nothing);
    let debug = format!("{server:?}");
    assert!(
        debug.contains("propagator: Some(TracePropagator)"),
        "{debug}"
    );
}
