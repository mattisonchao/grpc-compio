//! Metrics for the observability interop cases: grpc-compio-otel records
//! into an in-memory OpenTelemetry SDK, and [`Metrics::write`] writes what
//! it recorded in the form `scripts/interop/obs.sh` compares with gRPC
//! C++'s Prometheus output.
//!
//! The form is one line per data point, `family|key=value,key=value`, with
//! the names OpenTelemetry's Prometheus exporters give: dots become
//! underscores, the unit `s` adds `_seconds` and `By` adds `_bytes` (a
//! `{...}` annotation adds nothing), and a counter ends in `_total`. Lines
//! are sorted and unique.

use std::collections::BTreeSet;
use std::path::Path;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, MeterProvider};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

/// An OpenTelemetry meter provider whose metrics stay in memory.
pub struct Metrics {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// A provider with nothing recorded yet.
    pub fn new() -> Self {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        Metrics { provider, exporter }
    }

    /// The meter grpc-compio-otel's instruments are made with.
    pub fn meter(&self) -> Meter {
        self.provider.meter("grpc-compio-interop")
    }

    /// The data points recorded so far, one line each.
    pub fn lines(&self) -> Vec<String> {
        if self.provider.force_flush().is_err() {
            return Vec::new();
        }
        let Ok(exported) = self.exporter.get_finished_metrics() else {
            return Vec::new();
        };
        let Some(last) = exported.last() else {
            return Vec::new();
        };
        let mut lines = BTreeSet::new();
        for scope in last.scope_metrics() {
            for metric in scope.metrics() {
                lines.extend(metric_lines(metric));
            }
        }
        lines.into_iter().collect()
    }

    /// Writes [`lines`](Self::lines) to `path`, replacing it.
    pub fn write(&self, path: &Path) -> std::io::Result<()> {
        let mut text = self.lines().join("\n");
        text.push('\n');
        // Write then rename, so a reader never sees half a file.
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, text)?;
        std::fs::rename(tmp, path)
    }
}

/// The Prometheus family name of an instrument.
fn family(name: &str, unit: &str, counter: bool) -> String {
    let mut family = name.replace('.', "_");
    match unit {
        "s" => family.push_str("_seconds"),
        "By" => family.push_str("_bytes"),
        _ => {}
    }
    if counter {
        family.push_str("_total");
    }
    family
}

fn line<'a>(family: &str, attributes: impl Iterator<Item = &'a KeyValue>) -> String {
    let mut labels: Vec<String> = attributes
        .map(|kv| format!("{}={}", kv.key.as_str().replace('.', "_"), kv.value))
        .collect();
    labels.sort();
    format!("{family}|{}", labels.join(","))
}

fn metric_lines(metric: &Metric) -> Vec<String> {
    let (name, unit) = (metric.name(), metric.unit());
    match metric.data() {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
            let family = family(name, unit, sum.is_monotonic());
            sum.data_points()
                .map(|p| line(&family, p.attributes()))
                .collect()
        }
        AggregatedMetrics::U64(MetricData::Histogram(hist)) => {
            let family = family(name, unit, false);
            hist.data_points()
                .map(|p| line(&family, p.attributes()))
                .collect()
        }
        AggregatedMetrics::F64(MetricData::Histogram(hist)) => {
            let family = family(name, unit, false);
            hist.data_points()
                .map(|p| line(&family, p.attributes()))
                .collect()
        }
        // grpc-compio-otel records nothing else.
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_the_prometheus_exporters() {
        assert_eq!(
            family("grpc.client.attempt.duration", "s", false),
            "grpc_client_attempt_duration_seconds"
        );
        assert_eq!(
            family(
                "grpc.server.call.sent_total_compressed_message_size",
                "By",
                false
            ),
            "grpc_server_call_sent_total_compressed_message_size_bytes"
        );
        assert_eq!(
            family("grpc.client.attempt.started", "{attempt}", true),
            "grpc_client_attempt_started_total"
        );
    }

    #[test]
    fn recorded_points_become_sorted_lines() {
        let metrics = Metrics::new();
        let counter = metrics
            .meter()
            .u64_counter("grpc.server.call.started")
            .with_unit("{call}")
            .build();
        counter.add(
            1,
            &[KeyValue::new(
                "grpc.method",
                "grpc.testing.TestService/EmptyCall",
            )],
        );
        assert_eq!(
            metrics.lines(),
            ["grpc_server_call_started_total|grpc_method=grpc.testing.TestService/EmptyCall"]
        );
    }
}
