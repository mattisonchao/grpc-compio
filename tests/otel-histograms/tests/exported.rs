//! What `OtelObserver` exports, pinned: the scope, and each instrument's
//! name, unit, attribute keys and histogram buckets: as gRFCs A66 and A96
//! give them, but for the durations, which have nanometer's fixed latency
//! buckets. Runs on compio and on compio-sim.

#[path = "../../../crates/grpc-compio-otel/tests/common/mod.rs"]
mod common;

use std::net::SocketAddr;

use common::*;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::server::Server;
use grpc_compio::{GrpcMethod, Request, rt};
use grpc_compio_otel::OtelObserver;
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};

/// nanometer's latency buckets, in seconds: five per decade from 100 ns
/// to 63 s (Renard's R5), not A66's.
fn latency() -> Vec<f64> {
    let r5: [u64; 5] = [10, 16, 25, 40, 63];
    (0..45)
        .map(|i| (r5[i % 5] * 10u64.pow(i as u32 / 5 + 1)) as f64 / 1e9)
        .collect()
}
/// A66's size buckets, in bytes.
const SIZE_BUCKETS: &[f64] = &[
    0.0,
    1024.0,
    2048.0,
    4096.0,
    16384.0,
    65536.0,
    262144.0,
    1048576.0,
    4194304.0,
    16777216.0,
    67108864.0,
    268435456.0,
    1073741824.0,
    4294967296.0,
];
/// A96's buckets for retries and hedges.
const RETRY_BUCKETS: &[f64] = &[1.0, 2.0, 3.0, 4.0, 5.0];
/// A96's buckets for transparent retries.
const TRANSPARENT_BUCKETS: &[f64] = &[1.0, 2.0, 3.0, 4.0, 5.0, 10.0];

const SERVER: &[&str] = &["grpc.method", "grpc.status"];
const ATTEMPT: &[&str] = &["grpc.method", "grpc.status", "grpc.target"];
const PER_CALL: &[&str] = &["grpc.method", "grpc.target"];

/// One instrument as exported: name, unit, sorted attribute keys, and the
/// buckets of a histogram (`None` for a counter).
type Shape = (
    &'static str,
    &'static str,
    &'static [&'static str],
    Option<fn() -> Vec<f64>>,
);

fn size() -> Vec<f64> {
    SIZE_BUCKETS.to_vec()
}

fn retries() -> Vec<f64> {
    RETRY_BUCKETS.to_vec()
}

fn transparent() -> Vec<f64> {
    TRANSPARENT_BUCKETS.to_vec()
}

const SHAPES: &[Shape] = &[
    ("grpc.server.call.started", "{call}", &["grpc.method"], None),
    ("grpc.server.call.duration", "s", SERVER, Some(latency)),
    (
        "grpc.server.call.sent_total_compressed_message_size",
        "By",
        SERVER,
        Some(size),
    ),
    (
        "grpc.server.call.rcvd_total_compressed_message_size",
        "By",
        SERVER,
        Some(size),
    ),
    ("grpc.client.attempt.started", "{attempt}", PER_CALL, None),
    ("grpc.client.attempt.duration", "s", ATTEMPT, Some(latency)),
    (
        "grpc.client.attempt.sent_total_compressed_message_size",
        "By",
        ATTEMPT,
        Some(size),
    ),
    (
        "grpc.client.attempt.rcvd_total_compressed_message_size",
        "By",
        ATTEMPT,
        Some(size),
    ),
    ("grpc.client.call.duration", "s", ATTEMPT, Some(latency)),
    (
        "grpc.client.call.retries",
        "{retry}",
        PER_CALL,
        Some(retries),
    ),
    (
        "grpc.client.call.transparent_retries",
        "{transparent_retry}",
        PER_CALL,
        Some(transparent),
    ),
    (
        "grpc.client.call.hedges",
        "{hedge}",
        PER_CALL,
        Some(retries),
    ),
    ("grpc.client.call.retry_delay", "s", PER_CALL, Some(latency)),
];

const A96: [&str; 4] = [
    "grpc.client.call.retries",
    "grpc.client.call.transparent_retries",
    "grpc.client.call.hedges",
    "grpc.client.call.retry_delay",
];

/// A client of `addr` recording A96's instruments too, with `config` as
/// its service config when given.
fn client(metrics: &Metrics, addr: SocketAddr, config: Option<&str>) -> Client<Channel> {
    let mut endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    if let Some(config) = config {
        endpoint = endpoint.service_config(config.parse::<ServiceConfig>().unwrap());
    }
    let observer = OtelObserver::client(metrics.provider(), "test-target").enable_metrics(A96);
    Client::new(endpoint.connect_lazy().observer(observer))
}

/// A config for `test.Svc/Fail` with `policy`.
fn config(policy: &str) -> String {
    format!(
        r#"{{"methodConfig": [{{"name": [{{"service": "test.Svc", "method": "Fail"}}], {policy}}}]}}"#
    )
}

fn named(method: &'static str) -> Request<Num> {
    let mut request = Request::new(num(1));
    request
        .extensions_mut()
        .insert(GrpcMethod::new("test.Svc", method));
    request
}

/// The sorted keys of `attributes`.
fn keys<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> Vec<String> {
    let mut keys: Vec<String> = attributes.map(|kv| kv.key.to_string()).collect();
    keys.sort();
    keys
}

/// Checks the metric `name` in `collected` against its shape.
fn check(collected: &ResourceMetrics, (name, unit, attributes, buckets): Shape) {
    let (scope, metric) = collected
        .scope_metrics()
        .flat_map(|scope| scope.metrics().map(move |metric| (scope.scope(), metric)))
        .find(|(_, metric)| metric.name() == name)
        .unwrap_or_else(|| panic!("{name} was not exported"));
    assert_eq!(scope.name(), "grpc-compio", "{name}");
    assert_eq!(scope.version(), None, "{name}");
    assert_eq!(metric.unit(), unit, "{name}");
    let mut seen = Vec::new();
    let check_buckets = |bounds: Vec<f64>| {
        let wanted = buckets.map(|b| b());
        assert_eq!(
            wanted.as_ref().map(|w| w.len()),
            Some(bounds.len()),
            "{name}"
        );
        for (got, want) in bounds.iter().zip(wanted.iter().flatten()) {
            assert!((got - want).abs() <= want * 1e-9, "{name}: {bounds:?}");
        }
    };
    match metric.data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
            assert!(buckets.is_none(), "{name} is a counter");
            seen.extend(sum.data_points().map(|p| keys(p.attributes())));
        }
        AggregatedMetrics::U64(MetricData::Histogram(histogram)) => {
            for p in histogram.data_points() {
                check_buckets(p.bounds().collect());
                seen.push(keys(p.attributes()));
            }
        }
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
            for p in histogram.data_points() {
                check_buckets(p.bounds().collect());
                seen.push(keys(p.attributes()));
            }
        }
        other => panic!("{name}: unexpected data {other:?}"),
    }
    assert!(!seen.is_empty(), "{name} has no points");
    for keys in seen {
        assert_eq!(keys, attributes, "{name}");
    }
}

#[test]
fn names_units_labels_and_buckets_are_unchanged() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder().observer(OtelObserver::new(metrics.provider()))).await;
        // A plain call, two retries, a hedge, and a transparent retry.
        let plain = client(&metrics, server.addr, None);
        plain
            .unary(named("Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let retrying = client(
            &metrics,
            server.addr,
            Some(&config(
                r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                    "maxBackoff": "0.01s", "backoffMultiplier": 1,
                    "retryableStatusCodes": ["INVALID_ARGUMENT"]}"#,
            )),
        );
        retrying
            .unary(named("Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        let hedging = client(
            &metrics,
            server.addr,
            Some(&config(
                r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "1s",
                    "nonFatalStatusCodes": ["INVALID_ARGUMENT"]}"#,
            )),
        );
        hedging
            .unary(named("Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        let refusing = client(&metrics, refuse_first().await, None);
        refusing
            .unary(named("Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        // Every server call ended: 1 + 3 + 2.
        metrics.settle("grpc.server.call.duration", &[], 6).await;
        let collected = metrics.collect();
        for shape in SHAPES {
            check(&collected, *shape);
        }
        for c in [plain, retrying, hedging, refusing] {
            c.inner().close();
        }
        server.shutdown().await;
    });
}
