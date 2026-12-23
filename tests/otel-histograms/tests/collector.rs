//! `HistogramCollector` gives nanometer's histograms as
//! `opentelemetry-prometheus` gives the SDK's: the same family name, help,
//! type, labels and buckets for the same histogram; and a server's call
//! durations and sizes reach a Prometheus registry next to the exporter's
//! counters. Runs on compio and on compio-sim.

#[path = "../../../crates/grpc-compio-otel/tests/common/mod.rs"]
mod common;

use std::time::Duration;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::server::Server;
use grpc_compio::{GrpcMethod, Request, rt};
use grpc_compio_otel::{HistogramCollector, OtelObserver};
use nanometer::{HistogramDef, LatencyDef};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use prometheus::proto::MetricFamily;
use prometheus::{Registry, TextEncoder};

/// A registry with the official exporter on a provider, and the collector.
fn registry() -> (Registry, SdkMeterProvider) {
    let registry = Registry::new();
    let exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .build()
        .unwrap();
    let provider = SdkMeterProvider::builder().with_reader(exporter).build();
    registry
        .register(Box::new(HistogramCollector::default()))
        .unwrap();
    (registry, provider)
}

fn family<'a>(families: &'a [MetricFamily], name: &str) -> &'a MetricFamily {
    families
        .iter()
        .find(|f| f.name() == name)
        .unwrap_or_else(|| {
            panic!(
                "no {name}: {:?}",
                families.iter().map(|f| f.name()).collect::<Vec<_>>()
            )
        })
}

/// The family as text, with `from` renamed `to`, and sums left out when
/// `sums` is false (a latency's sum is kept in clock ticks).
fn text(family: &MetricFamily, from: &str, to: &str, sums: bool) -> String {
    let text = TextEncoder::new()
        .encode_to_string(std::slice::from_ref(family))
        .unwrap()
        .replace(from, to);
    text.lines()
        .filter(|line| sums || !line.contains("_sum"))
        .collect::<Vec<_>>()
        .join("\n")
}

const SIZE_BOUNDS: &[u64] = &[0, 1024, 2048, 4096, 16384];
const NANO_SIZE: HistogramDef = HistogramDef::new("cmp.nano.size")
    .unit("By")
    .description("Bytes per thing.")
    .buckets(SIZE_BOUNDS);
const NANO_TIME: LatencyDef = LatencyDef::new("cmp.nano.time").description("Time per thing.");

#[test]
fn families_match_the_exporters() {
    let (registry, provider) = registry();
    let attributes = [
        KeyValue::new("grpc.method", "a.B/C"),
        KeyValue::new("grpc.status", "OK"),
    ];
    let sdk = provider.meter("cmp");
    let sdk_size = sdk
        .u64_histogram("cmp.sdk.size")
        .with_unit("By")
        .with_description("Bytes per thing.")
        .with_boundaries(SIZE_BOUNDS.iter().map(|&b| b as f64).collect())
        .build();
    // nanometer's latency bounds, in seconds: 100 ns to 63 s, R5.
    let r5: [u64; 5] = [10, 16, 25, 40, 63];
    let latency_bounds: Vec<f64> = (0..45)
        .map(|i| (r5[i % 5] * 10u64.pow(i as u32 / 5 + 1)) as f64 / 1e9)
        .collect();
    let sdk_time = sdk
        .f64_histogram("cmp.sdk.time")
        .with_unit("s")
        .with_description("Time per thing.")
        .with_boundaries(latency_bounds)
        .build();
    let nano = nanometer::Meter::new(&provider, "cmp");
    let nano_size = nano.histogram(NANO_SIZE, &attributes);
    let nano_time = nano.latency(NANO_TIME, &attributes);
    for (size, micros) in [(0, 3), (700, 40), (3000, 2_000), (1 << 20, 900_000)] {
        sdk_size.record(size, &attributes);
        nano_size.record(size);
        sdk_time.record(Duration::from_micros(micros).as_secs_f64(), &attributes);
        nano_time.record(Duration::from_micros(micros));
    }
    let families = registry.gather();
    let sdk_size = text(
        family(&families, "cmp_sdk_size_bytes"),
        "cmp_sdk",
        "cmp_x",
        true,
    );
    let nano_size = text(
        family(&families, "cmp_nano_size_bytes"),
        "cmp_nano",
        "cmp_x",
        true,
    );
    assert_eq!(nano_size, sdk_size);
    let sdk_time = text(
        family(&families, "cmp_sdk_time_seconds"),
        "cmp_sdk",
        "cmp_x",
        false,
    );
    let nano_time = text(
        family(&families, "cmp_nano_time_seconds"),
        "cmp_nano",
        "cmp_x",
        false,
    );
    assert_eq!(nano_time, sdk_time);
}

#[test]
fn a_servers_histograms_reach_the_registry() {
    rt::test(|| async {
        let (registry, provider) = registry();
        let server = start(Server::builder().observer(OtelObserver::new(&provider))).await;
        let client = Client::new(
            Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .connect_lazy(),
        );
        let mut request = Request::new(num(5));
        request
            .extensions_mut()
            .insert(GrpcMethod::new("test.Svc", "Echo"));
        client
            .unary(request, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        server.shutdown().await;
        let families = registry.gather();
        let started = family(&families, "grpc_server_call_started_total");
        assert!(!started.get_metric().is_empty());
        for name in [
            "grpc_server_call_duration_seconds",
            "grpc_server_call_sent_total_compressed_message_size_bytes",
            "grpc_server_call_rcvd_total_compressed_message_size_bytes",
        ] {
            let text = text(family(&families, name), "", "", true);
            assert!(
                text.contains(r#"grpc_method="test.Svc/Echo""#)
                    && text.contains(r#"grpc_status="OK""#)
                    && text.contains(r#"otel_scope_name="grpc-compio""#),
                "{text}"
            );
        }
    });
}
