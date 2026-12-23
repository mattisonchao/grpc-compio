//! The call counters `OtelObserver` records through nanometer, read through
//! the official SDK (its histograms need the patched one: they are tested
//! in tests/otel-histograms). Each observer is one slot's: slots recording
//! the same series add up, a slot that ends keeps its counts, and series
//! past the bound go to the overflow series. Runs on compio and on
//! compio-sim.

mod common;

use std::net::SocketAddr;

use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, TelemetryLabel};
use grpc_compio::server::Server;
use grpc_compio::{GrpcMethod, Request, rt};
use grpc_compio_otel::OtelObserver;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};

const SERVER_STARTED: &str = "grpc.server.call.started";
const ATTEMPT_STARTED: &str = "grpc.client.attempt.started";

fn plain_client(addr: SocketAddr) -> Client<Channel> {
    Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    )
}

/// `test.Svc/<method>` as a generated client names it.
fn named(method: &'static str) -> Request<Num> {
    let mut request = Request::new(num(1));
    request
        .extensions_mut()
        .insert(GrpcMethod::new("test.Svc", method));
    request
}

async fn echo(client: &Client<Channel>) {
    client
        .unary(named("Echo"), "/test.Svc/Echo", Codec::default())
        .await
        .unwrap();
}

#[test]
fn counters_have_a66_names_units_attributes_and_scope() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder().observer(OtelObserver::new(metrics.provider()))).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy()
            .observer(OtelObserver::client(metrics.provider(), "counters-scope"));
        let client = Client::new(channel);
        echo(&client).await;
        // A method the server doesn't register, in a generic call: `other`.
        client
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        let echo_method = [("grpc.method", "test.Svc/Echo")];
        assert_eq!(metrics.counter(SERVER_STARTED, &echo_method), 1);
        assert_eq!(
            metrics.counter(SERVER_STARTED, &[("grpc.method", "other")]),
            1
        );
        let target = ("grpc.target", "dns:///counters-scope");
        assert_eq!(
            metrics.counter(ATTEMPT_STARTED, &[target, ("grpc.method", "test.Svc/Echo")]),
            1
        );
        assert_eq!(
            metrics.counter(ATTEMPT_STARTED, &[target, ("grpc.method", "other")]),
            1
        );
        assert_eq!(metrics.unit(SERVER_STARTED), "{call}");
        assert_eq!(metrics.unit(ATTEMPT_STARTED), "{attempt}");
        for p in metrics.points(SERVER_STARTED) {
            let keys: Vec<&str> = p.attributes.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(keys, ["grpc.method"]);
        }
        for p in metrics.points(ATTEMPT_STARTED) {
            let keys: Vec<&str> = p.attributes.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(keys, ["grpc.method", "grpc.target"]);
        }
        let collected = metrics.collect();
        let (scope, metric) = collected
            .scope_metrics()
            .flat_map(|scope| scope.metrics().map(move |m| (scope.scope(), m)))
            .find(|(_, m)| m.name() == SERVER_STARTED)
            .unwrap();
        assert_eq!(scope.name(), "grpc-compio");
        assert_eq!(scope.version(), None);
        assert!(
            matches!(metric.data(), AggregatedMetrics::U64(MetricData::Sum(sum)) if sum.is_monotonic()),
            "a counter"
        );
        server.shutdown().await;
    });
}

/// Two slots' observers recording the same method add up in one series,
/// and an observer that is gone (a slot that ended) keeps its counts.
#[test]
fn slots_add_up_and_keep_their_counts() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let first = start(Server::builder().observer(OtelObserver::new(metrics.provider()))).await;
        let second = start(Server::builder().observer(OtelObserver::new(metrics.provider()))).await;
        echo(&plain_client(first.addr)).await;
        echo(&plain_client(second.addr)).await;
        echo(&plain_client(second.addr)).await;
        let echo_method = [("grpc.method", "test.Svc/Echo")];
        assert_eq!(metrics.counter(SERVER_STARTED, &echo_method), 3);
        assert_eq!(metrics.points(SERVER_STARTED).len(), 1, "one series");
        // The servers stop and drop their observers' handles.
        first.shutdown().await;
        second.shutdown().await;
        assert_eq!(metrics.counter(SERVER_STARTED, &echo_method), 3);
    });
}

/// Two threads, each with its own observer and server, record the same
/// series at once: the exported count is their sum.
#[cfg(not(compio_sim))]
#[test]
fn two_threads_recording_one_series_add_up() {
    let metrics = Metrics::shared();
    let before = metrics.counter(SERVER_STARTED, &[("grpc.method", "test.Svc/Echo")]);
    let threads: Vec<_> = [40, 60]
        .into_iter()
        .map(|calls| {
            let provider = metrics.provider().clone();
            // Benchmarks and tests may start threads of their own.
            #[allow(clippy::disallowed_methods)]
            std::thread::spawn(move || {
                rt::block_on(async move {
                    let server =
                        start(Server::builder().observer(OtelObserver::new(&provider))).await;
                    let client = plain_client(server.addr);
                    for _ in 0..calls {
                        echo(&client).await;
                    }
                    server.shutdown().await;
                })
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let after = metrics.counter(SERVER_STARTED, &[("grpc.method", "test.Svc/Echo")]);
    assert_eq!(after - before, 100);
}

/// A client attempt counter with the custom label (gRFC A108) keeps 1024
/// series per observer; calls past that count in the overflow series.
#[test]
fn series_past_the_bound_go_to_the_overflow_series() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let observer = OtelObserver::client(metrics.provider(), "counters-overflow")
            .optional_labels(["grpc.client.call.custom"]);
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy()
            .observer(observer);
        let client = Client::new(channel);
        for i in 0..1030 {
            let mut request = named("Echo");
            request
                .extensions_mut()
                .insert(TelemetryLabel::new(format!("label-{i}")));
            client
                .unary(request, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
        }
        let target = ("grpc.target", "dns:///counters-overflow");
        assert_eq!(metrics.counter(ATTEMPT_STARTED, &[target]), 1024);
        assert_eq!(
            metrics.counter(ATTEMPT_STARTED, &[("otel.metric.overflow", "true")]),
            6
        );
        server.shutdown().await;
    });
}
