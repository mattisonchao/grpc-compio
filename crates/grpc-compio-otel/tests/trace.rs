//! `OtelPropagator` with `tracing-opentelemetry`: a call's client, attempt
//! and server spans form one OpenTelemetry trace across the wire, with
//! A72's names, kinds and statuses, over W3C `traceparent` or
//! `grpc-trace-bin`. Runs on compio and on compio-sim.

mod common;

use std::net::SocketAddr;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_otel::OtelPropagator;
use opentelemetry::trace::{SpanId, SpanKind, Status, TraceId, TracerProvider as _};
use opentelemetry_sdk::trace::{IdGenerator, InMemorySpanExporter, SdkTracerProvider, SpanData};
use tracing_subscriber::layer::SubscriberExt;

/// Trace and span IDs from the run's generator, so a simulated run replays:
/// random IDs would change the encoded size of the trace headers.
#[derive(Debug)]
struct SeededIds;

impl IdGenerator for SeededIds {
    fn new_trace_id(&self) -> TraceId {
        let id = (u128::from(rt::random_u64()) << 64) | u128::from(rt::random_u64());
        TraceId::from_bytes(id.to_be_bytes())
    }

    fn new_span_id(&self) -> SpanId {
        SpanId::from_bytes(rt::random_u64().to_be_bytes())
    }
}

/// The exporter, behind a global subscriber installed once (core threads
/// need it too); the guard keeps the tests in turn.
fn exporter() -> (InMemorySpanExporter, MutexGuard<'static, ()>) {
    static EXPORTER: OnceLock<InMemorySpanExporter> = OnceLock::new();
    static TURN: Mutex<()> = Mutex::new(());
    let turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let exporter = EXPORTER
        .get_or_init(|| {
            let exporter = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_id_generator(SeededIds)
                .with_simple_exporter(exporter.clone())
                .build();
            let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
            let subscriber = tracing_subscriber::registry().with(layer);
            tracing::subscriber::set_global_default(subscriber).unwrap();
            exporter
        })
        .clone();
    (exporter, turn)
}

/// Waits for the finished span named `name`.
async fn finished(exporter: &InMemorySpanExporter, name: &str) -> SpanData {
    for _ in 0..500 {
        let spans = exporter.get_finished_spans().unwrap();
        if let Some(span) = spans.into_iter().find(|s| s.name == name) {
            return span;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("no span {name}: {:?}", exporter.get_finished_spans());
}

fn client(addr: SocketAddr, propagator: OtelPropagator) -> Client<grpc_compio::client::Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .trace_propagator(propagator);
    Client::new(endpoint.connect_lazy())
}

/// One call's spans make one trace: client call, attempt, server call.
async fn one_trace(
    exporter: InMemorySpanExporter,
    client_side: OtelPropagator,
    server_side: OtelPropagator,
) {
    exporter.reset();
    let server = start(Server::builder().trace_propagator(server_side)).await;
    let c = client(server.addr, client_side);
    c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
        .await
        .unwrap();
    let err = c
        .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
        .await
        .unwrap_err();
    assert_ne!(err.code(), Code::Ok);

    let call = finished(&exporter, "Sent.test.Svc.Echo").await;
    let attempt = finished(&exporter, "Attempt.test.Svc.Echo").await;
    let served = finished(&exporter, "Recv.test.Svc.Echo").await;
    assert_eq!(call.span_kind, SpanKind::Client);
    assert_eq!(served.span_kind, SpanKind::Server);
    assert_eq!(call.parent_span_id, SpanId::INVALID);
    assert_eq!(attempt.parent_span_id, call.span_context.span_id());
    assert_eq!(served.parent_span_id, attempt.span_context.span_id());
    let trace = call.span_context.trace_id();
    for span in [&attempt, &served] {
        assert_eq!(span.span_context.trace_id(), trace);
    }
    assert!(served.parent_span_is_remote);
    for span in [&call, &attempt, &served] {
        assert_eq!(span.status, Status::Unset, "{}", span.name);
    }

    // A failed call's spans are errors, with the status message.
    let failed = finished(&exporter, "Recv.test.Svc.Fail").await;
    let sent = finished(&exporter, "Sent.test.Svc.Fail").await;
    for span in [&failed, &sent] {
        assert_eq!(
            span.status,
            Status::error(err.message().to_owned()),
            "{}",
            span.name
        );
    }
    assert_ne!(sent.span_context.trace_id(), trace);
    assert_eq!(failed.span_context.trace_id(), sent.span_context.trace_id());
    c.inner().close();
    server.shutdown().await;
}

#[test]
fn traceparent() {
    let (exporter, _turn) = exporter();
    rt::test(|| {
        one_trace(
            exporter.clone(),
            OtelPropagator::new(),
            OtelPropagator::new(),
        )
    });
}

#[test]
fn grpc_trace_bin() {
    // A server reads grpc-trace-bin whatever it would send.
    let binary_only = OtelPropagator::new().w3c(false).grpc_trace_bin(true);
    let (exporter, _turn) = exporter();
    rt::test(|| one_trace(exporter.clone(), binary_only.clone(), OtelPropagator::new()));
}

#[test]
fn both_headers() {
    let both = OtelPropagator::new().grpc_trace_bin(true);
    let (exporter, _turn) = exporter();
    rt::test(|| {
        one_trace(
            exporter.clone(),
            both.clone(),
            OtelPropagator::new().w3c(false),
        )
    });
}

/// Without a propagator on the server, its span starts a trace of its own.
#[test]
fn no_server_propagator() {
    let (exporter, _turn) = exporter();
    rt::test(|| {
        let exporter = exporter.clone();
        async move {
            exporter.reset();
            let server = start(Server::builder()).await;
            let c = client(server.addr, OtelPropagator::new());
            c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            let call = finished(&exporter, "Sent.test.Svc.Echo").await;
            let served = finished(&exporter, "Recv.test.Svc.Echo").await;
            assert_ne!(served.span_context.trace_id(), call.span_context.trace_id());
            c.inner().close();
            server.shutdown().await;
        }
    });
}
