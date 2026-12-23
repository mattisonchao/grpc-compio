//! A plain (synchronous) gauge registered by a component outside
//! grpc-compio (gRFC A79's instruments registry): `OtelMetrics` makes an
//! OpenTelemetry gauge for it, and `record_gauge` sets it. A process of its
//! own, since the registry is process-wide.

mod common;

use common::*;
use grpc_compio::metrics::{self, InstrumentKind, MetricDescriptor, MetricsRecorder, TARGET};
use grpc_compio_otel::OtelMetrics;

static DEPTH: MetricDescriptor = MetricDescriptor::new(
    "example.queue.depth",
    "EXPERIMENTAL. Calls waiting in the example queue.",
    "{call}",
    InstrumentKind::Gauge,
    &[TARGET],
    &[],
);

#[test]
fn a_registered_gauge_records_its_last_value() {
    metrics::register_metric(&DEPTH).unwrap();
    let metrics = Metrics::new();
    let recorder = OtelMetrics::builder()
        .enable_metrics([DEPTH.name])
        .build(metrics.provider());
    recorder.record_gauge(&DEPTH, 5, &["dns:///a"], &[]);
    recorder.record_gauge(&DEPTH, 3, &["dns:///a"], &[]);
    assert_eq!(metrics.unit(DEPTH.name), "{call}");
    assert_eq!(
        metrics.counter(DEPTH.name, &[("grpc.target", "dns:///a")]),
        3
    );
}
