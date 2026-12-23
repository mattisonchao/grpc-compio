//! gRFC A78 in OpenTelemetry: `OtelMetrics` records the metrics of
//! load-balancing policies and the xDS client with their names, units and
//! labels, only those enabled, with optional labels only when asked for.
//! Runs on compio and on compio-sim.

mod common;

use std::sync::Arc;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::metrics::{
    MetricsRecorder, MetricsScope, SUBCHANNEL_OPEN_CONNECTIONS, WRR_ENDPOINT_WEIGHTS,
    WRR_RR_FALLBACK, XDS_CLIENT_CONNECTED, XDS_CLIENT_RESOURCES,
};
use grpc_compio::transport::Server;
use grpc_compio::{Request, rt};
use grpc_compio_otel::OtelMetrics;

const SUCCEEDED: &str = "grpc.lb.pick_first.connection_attempts_succeeded";
const FAILED: &str = "grpc.lb.pick_first.connection_attempts_failed";
const LOCALITY: &str = "{region=r, zone=z, sub_zone=s}";

#[test]
fn pick_first_metrics_reach_opentelemetry_when_enabled() {
    rt::test(|| async {
        let metrics = Metrics::new();
        // Only the successes are enabled.
        let recorder = OtelMetrics::builder()
            .enable_metrics([SUCCEEDED, FAILED])
            .disable_metrics([FAILED])
            .build(metrics.provider());
        assert!(recorder.is_enabled(SUCCEEDED));
        assert!(!recorder.is_enabled(FAILED));
        let running = start(Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", running.addr))
            .unwrap()
            .metrics_recorder(Arc::new(recorder))
            .metrics_target("dns:///test-target")
            .connect_lazy();
        let client = Client::new(channel.clone());
        client
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            metrics.counter(SUCCEEDED, &[("grpc.target", "dns:///test-target")]),
            1
        );
        assert_eq!(metrics.unit(SUCCEEDED), "{attempt}");
        assert!(metrics.points(FAILED).is_empty());
        channel.close();
        running.shutdown().await;
    });
}

#[test]
fn optional_labels_are_recorded_only_when_asked_for() {
    let metrics = Metrics::new();
    let all = [
        "grpc.lb.wrr.rr_fallback",
        "grpc.lb.wrr.endpoint_weights",
        "grpc.xds_client.connected",
    ];
    let plain = OtelMetrics::builder()
        .enable_metrics(all)
        .build(metrics.provider());
    plain.add_counter(&WRR_RR_FALLBACK, 1, &["t1"], &[LOCALITY]);
    let labelled = OtelMetrics::builder()
        .enable_metrics(all)
        .optional_labels(["grpc.lb.locality"])
        .build(metrics.provider());
    labelled.add_counter(&WRR_RR_FALLBACK, 2, &["t2"], &[LOCALITY]);
    labelled.record_histogram(&WRR_ENDPOINT_WEIGHTS, 2.5, &["t2"], &[LOCALITY]);
    // A callback gauge (gRFC A79): its callback reports when the meter
    // collects.
    let scope = MetricsScope::new(Arc::new(labelled.clone()), "t2");
    let _connected = scope.register_callback(&[&XDS_CLIENT_CONNECTED], |reporter| {
        reporter.report(&XDS_CLIENT_CONNECTED, 1, &["xds.example.com:443"], &[]);
    });

    let points = metrics.points("grpc.lb.wrr.rr_fallback");
    let t1 = points
        .iter()
        .find(|p| p.attributes.contains(&("grpc.target".into(), "t1".into())))
        .expect("t1");
    assert_eq!(t1.attributes.len(), 1, "no locality: {t1:?}");
    assert_eq!(
        metrics.counter(
            "grpc.lb.wrr.rr_fallback",
            &[("grpc.target", "t2"), ("grpc.lb.locality", LOCALITY)]
        ),
        2
    );
    assert_eq!(
        metrics.histogram(
            "grpc.lb.wrr.endpoint_weights",
            &[("grpc.lb.locality", LOCALITY)]
        ),
        (1, 2.5)
    );
    assert_eq!(
        metrics.counter(
            "grpc.xds_client.connected",
            &[
                ("grpc.target", "t2"),
                ("grpc.xds.server", "xds.example.com:443")
            ]
        ),
        1
    );
    assert_eq!(metrics.unit("grpc.lb.wrr.endpoint_weights"), "{weight}");
    assert_eq!(metrics.unit("grpc.xds_client.connected"), "{bool}");
    // Off by default: nothing.
    let none = OtelMetrics::builder().build(metrics.provider());
    assert!(!none.is_enabled("grpc.lb.wrr.rr_fallback"));
    let off = OtelMetrics::builder()
        .enable_metrics(all)
        .disable_all_metrics()
        .build(metrics.provider());
    assert!(!off.is_enabled("grpc.lb.wrr.rr_fallback"));
}

/// Metrics that aren't enabled aren't recorded, of any kind; `Debug`
/// names the enabled ones.
#[test]
fn disabled_metrics_of_every_kind_are_not_recorded() {
    let metrics = Metrics::new();
    let recorder = OtelMetrics::builder()
        .enable_metrics([SUCCEEDED])
        .build(metrics.provider());
    recorder.add_counter(&WRR_RR_FALLBACK, 1, &["t"], &[LOCALITY]);
    recorder.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &["t"], &[LOCALITY]);
    recorder.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["t", "xds.example.com:443"], &[]);
    assert!(metrics.points("grpc.lb.wrr.rr_fallback").is_empty());
    assert!(metrics.points("grpc.lb.wrr.endpoint_weights").is_empty());
    assert!(metrics.points("grpc.xds_client.connected").is_empty());
    let debug = format!("{recorder:?}");
    assert!(debug.starts_with("OtelMetrics"), "{debug}");
    assert!(debug.contains(SUCCEEDED), "{debug}");
}

#[test]
fn up_down_counters_and_callback_gauges() {
    let metrics = Metrics::new();
    let recorder = OtelMetrics::builder()
        .enable_metrics([
            "grpc.subchannel.open_connections",
            "grpc.xds_client.resources",
        ])
        .optional_labels(["grpc.security_level"])
        .build(metrics.provider());
    let open = &SUBCHANNEL_OPEN_CONNECTIONS;
    recorder.add_up_down_counter(open, 2, &["t"], &["privacy_and_integrity", "", ""]);
    recorder.add_up_down_counter(open, -1, &["t"], &["privacy_and_integrity", "", ""]);
    assert_eq!(
        metrics.counter(
            "grpc.subchannel.open_connections",
            &[
                ("grpc.target", "t"),
                ("grpc.security_level", "privacy_and_integrity")
            ]
        ),
        1
    );
    assert_eq!(
        metrics.unit("grpc.subchannel.open_connections"),
        "{connection}"
    );

    // A callback runs at each collection, until its registration drops.
    let scope = MetricsScope::new(Arc::new(recorder.clone()), "xds:///svc");
    let registration = scope.register_callback(&[&XDS_CLIENT_RESOURCES], |reporter| {
        let labels = ["#old", "acked", "envoy.config.listener.v3.Listener"];
        reporter.report(&XDS_CLIENT_RESOURCES, 3, &labels, &[]);
        // Another gauge's report isn't this gauge's.
        reporter.report(&XDS_CLIENT_CONNECTED, 1, &["s"], &[]);
    });
    let wanted = [
        ("grpc.target", "xds:///svc"),
        ("grpc.xds.cache_state", "acked"),
    ];
    assert_eq!(metrics.counter("grpc.xds_client.resources", &wanted), 3);
    assert_eq!(metrics.points("grpc.xds_client.resources").len(), 1);
    drop(registration);
    assert!(metrics.points("grpc.xds_client.resources").is_empty());
    // A callback for gauges it doesn't record isn't kept.
    let _ignored = scope.register_callback(&[&XDS_CLIENT_CONNECTED], |_| unreachable!());
    assert!(metrics.points("grpc.xds_client.connected").is_empty());
}
