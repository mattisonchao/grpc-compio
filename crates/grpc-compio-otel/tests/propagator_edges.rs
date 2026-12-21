//! `OtelPropagator` on its own, with the OpenTelemetry layer installed (a
//! process of its own, since the subscriber is process-wide): nothing to
//! inject from a span without a trace, a parent's `tracestate` carried on,
//! and nothing to extract from a call without trace headers.

use std::sync::OnceLock;

use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::service::TracePropagator;
use grpc_compio_otel::OtelPropagator;
use opentelemetry::Context;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _,
};
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

fn layer() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        let provider = SdkTracerProvider::builder().build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))
            .unwrap();
    });
}

fn remote(state: &str) -> Context {
    Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_hex(TRACE).unwrap(),
        SpanId::from_hex("00f067aa0ba902b7").unwrap(),
        TraceFlags::SAMPLED,
        true,
        state.parse::<TraceState>().unwrap(),
    ))
}

#[test]
fn a_span_without_a_trace_injects_nothing() {
    layer();
    let mut metadata = MetadataMap::new();
    OtelPropagator::new()
        .grpc_trace_bin(true)
        .inject(&tracing::Span::none(), &mut metadata);
    assert!(metadata.is_empty(), "{metadata:?}");
}

#[test]
fn a_parents_tracestate_is_sent_on() {
    layer();
    let attempt = tracing::info_span!("attempt");
    let _ = attempt.set_parent(remote("vendor=1,other=2"));
    let mut metadata = MetadataMap::new();
    OtelPropagator::new().inject(&attempt, &mut metadata);
    let parent = metadata.get("traceparent").unwrap().to_str().unwrap();
    assert!(parent.starts_with(&format!("00-{TRACE}-")), "{parent}");
    assert_eq!(metadata.get("tracestate").unwrap(), "vendor=1,other=2");

    // Without a state, a stale `tracestate` is dropped.
    let bare = tracing::info_span!("bare");
    let _ = bare.set_parent(remote(""));
    let mut metadata = MetadataMap::new();
    metadata.insert("tracestate", MetadataValue::from_static("stale=1"));
    OtelPropagator::new().inject(&bare, &mut metadata);
    assert!(metadata.get("tracestate").is_none());
}

#[test]
fn a_call_without_trace_headers_keeps_its_own_trace() {
    layer();
    let call = tracing::info_span!("call");
    let before = call.context().span().span_context().trace_id();
    OtelPropagator::new()
        .grpc_trace_bin(true)
        .extract(&MetadataMap::new(), &call);
    assert_eq!(call.context().span().span_context().trace_id(), before);
}
