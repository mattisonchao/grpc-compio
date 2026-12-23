//! Every way a call can reach the observers' handles, through the official
//! SDK (which exports the counters; the histograms they also record are
//! checked in tests/otel-histograms): spans of every status code, retries,
//! hedges and transparent retries, the optional labels (set, unset and
//! past their bound), and the overload counters. Runs on compio and on
//! compio-sim.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client, RetryStats};
use grpc_compio::server::Server;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use grpc_compio::{Code, Request, Status, rt};
use grpc_compio_otel::{OtelObserver, OtelSpan};

const LOCALITY: &str = "grpc.lb.locality";
const BACKEND: &str = "grpc.lb.backend_service";
const CUSTOM: &str = "grpc.client.call.custom";
const A96: [&str; 4] = [
    "grpc.client.call.retries",
    "grpc.client.call.transparent_retries",
    "grpc.client.call.hedges",
    "grpc.client.call.retry_delay",
];

/// An observer that, at each call's start, also runs `runs` made-up spans
/// of its own through the observer it wraps, then follows the call itself.
struct Probe {
    observer: OtelObserver,
    runs: fn(&OtelObserver, &CallInfo<'_>),
}

impl CallObserver for Probe {
    type Span = OtelSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> OtelSpan {
        (self.runs)(&self.observer, call);
        self.observer.on_start(call)
    }
}

/// Spans of every status code, each with a retry's worth of events.
fn every_code(observer: &OtelObserver, call: &CallInfo<'_>) {
    for n in 0..17 {
        let span = observer.on_start(call);
        span.on_message_sent_bytes(3);
        span.on_message_received_bytes(5);
        span.on_optional_label(LOCALITY, "zone-a");
        span.on_optional_label(BACKEND, "cluster-1");
        span.on_optional_label("no.such.label", "x");
        span.on_attempt_end(&Status::unavailable("first attempt"));
        let mut stats = RetryStats::default();
        stats.retries = 2;
        stats.transparent_retries = 1;
        stats.hedges = 1;
        stats.retry_delay = Duration::from_millis(3);
        span.on_retry_stats(stats);
        let debug = format!("{span:?}");
        assert!(debug.contains("OtelSpan"), "{debug}");
        span.on_end(&Status::new(Code::from(n), ""), Duration::from_millis(1));
    }
}

/// Spans whose locality is new each time: past 1024, the overflow series.
fn many_localities(observer: &OtelObserver, call: &CallInfo<'_>) {
    for n in 0..1030 {
        let span = observer.on_start(call);
        span.on_optional_label(LOCALITY, &format!("zone-{n}"));
        span.on_end(&Status::ok(""), Duration::from_millis(1));
    }
}

fn client(
    addr: SocketAddr,
    observer: OtelObserver,
    runs: fn(&OtelObserver, &CallInfo<'_>),
) -> Client<grpc_compio::client::Channel> {
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
        .observer(Probe { observer, runs });
    Client::new(channel)
}

#[test]
fn every_code_label_and_retry_reaches_the_handles() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server_observer = OtelObserver::new(metrics.provider()).record_all_methods(true);
        assert_eq!(server_observer.target(), None);
        let debug = format!("{server_observer:?}");
        assert!(debug.starts_with("OtelObserver"), "{debug}");
        let server = start(Server::builder().observer(Probe {
            observer: server_observer,
            runs: every_code,
        }))
        .await;
        let observer = OtelObserver::client(metrics.provider(), "paths")
            .enable_metrics(A96.into_iter().chain(["grpc.client.attempt.started"]))
            .optional_labels([LOCALITY, BACKEND, CUSTOM, "no.such.label"]);
        assert_eq!(observer.target(), Some("dns:///paths"));
        let c = client(server.addr, observer, every_code);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        // The client: 17 made-up calls of two attempts, and the real one.
        let target = ("grpc.target", "dns:///paths");
        assert_eq!(
            metrics.counter("grpc.client.attempt.started", &[target]),
            17 * 2 + 1
        );
        // The server: 17 made-up calls and the real one, a method it names
        // although generic (`record_all_methods`).
        let echo = [("grpc.method", "test.Svc/Echo")];
        assert_eq!(metrics.counter("grpc.server.call.started", &echo), 18);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn labels_past_their_bound_go_to_the_overflow_series() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let observer = OtelObserver::client(metrics.provider(), "paths-overflow")
            .optional_labels([LOCALITY])
            .enable_metrics(["grpc.client.call.retries"]);
        let c = client(server.addr, observer, many_localities);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        // The attempt counter has no locality: one series, every call.
        assert_eq!(
            metrics.counter(
                "grpc.client.attempt.started",
                &[("grpc.target", "dns:///paths-overflow")]
            ),
            1031
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn overload_events_are_counted_on_servers_only() {
    let metrics = Metrics::shared();
    let observer = OtelObserver::new(metrics.provider());
    for event in [
        OverloadEvent::ConnectionRefused { peer: None },
        OverloadEvent::CallQueued { peer: None },
        OverloadEvent::CallShed { peer: None },
        OverloadEvent::CallOverMemoryBudget { peer: None },
        OverloadEvent::QueuedCallCancelled { peer: None },
        OverloadEvent::CallShed { peer: None },
    ] {
        observer.on_overload(event);
    }
    for (name, count) in [
        ("grpc_compio.server.connection.refused", 1),
        ("grpc_compio.server.call.queued", 1),
        ("grpc_compio.server.call.shed", 2),
        ("grpc_compio.server.call.over_memory_budget", 1),
        ("grpc_compio.server.call.queued_cancelled", 1),
    ] {
        assert_eq!(metrics.counter(name, &[]), count, "{name}");
    }
    assert_eq!(
        metrics.unit("grpc_compio.server.connection.refused"),
        "{connection}"
    );
    // A client observer has no overload counters.
    OtelObserver::client(metrics.provider(), "dns:///x")
        .on_overload(OverloadEvent::CallShed { peer: None });
    assert_eq!(metrics.counter("grpc_compio.server.call.shed", &[]), 2);
}

/// A server naming every method keeps 1024 names, then `other`: its 1025th
/// series of a metric goes to the overflow series.
#[test]
fn a_server_past_its_bound_counts_in_the_overflow_series() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let observer = OtelObserver::new(metrics.provider()).record_all_methods(true);
        let server = start(Server::builder().observer(observer)).await;
        let c = Client::new(
            Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .connect_lazy(),
        );
        for n in 0..1030 {
            let path = format!("/test.Many/M{n}");
            let _ = c.unary(Request::new(num(1)), &path, Codec::default()).await;
        }
        let overflow = metrics.counter(
            "grpc.server.call.started",
            &[("otel.metric.overflow", "true")],
        );
        assert!(overflow >= 1, "{overflow}");
        c.inner().close();
        server.shutdown().await;
    });
}
