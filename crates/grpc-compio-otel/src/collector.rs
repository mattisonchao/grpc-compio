//! [`HistogramCollector`]: nanometer's histograms as Prometheus families
//! (the `prometheus` feature).

use nanometer::Producer;
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::MetricProducer;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, HistogramDataPoint, MetricData};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Bucket, Histogram, LabelPair, Metric, MetricFamily, MetricType};

/// Gives nanometer's histograms (the call durations and sizes
/// [`OtelObserver`](crate::OtelObserver) records) to a Prometheus
/// registry, with the family names, help, labels and buckets that
/// `opentelemetry-prometheus` gives the SDK's histograms. Register it next
/// to the exporter, which serves the counters and gauges:
///
/// ```ignore
/// let registry = prometheus::Registry::new();
/// let exporter = opentelemetry_prometheus::exporter().with_registry(registry.clone()).build()?;
/// let provider = SdkMeterProvider::builder().with_reader(exporter).build();
/// registry.register(Box::new(HistogramCollector::default()))?;
/// ```
///
/// - It covers every nanometer histogram in the process, whichever library
///   made it: an app that registers a collector of its own for them must
///   not register this one too, or each family is served twice.
/// - Each series carries the `otel_scope_name` label, as the exporter's
///   do (and no `otel_scope_version`: nanometer's scopes have none).
/// - The exporter's `target_info` family and its options to change names
///   (no unit suffixes, a namespace) don't apply here.
/// - Durations use nanometer's latency buckets, not the exporter's.
/// - Don't also record an SDK histogram under one of the A66 names
///   (`grpc.server.call.duration`, ...): the registry merges the families
///   of one name, and the two would mix.
#[derive(Debug)]
pub struct HistogramCollector {
    producer: Producer,
    desc: Desc,
}

impl HistogramCollector {
    /// A collector of every nanometer histogram in the process.
    pub fn new() -> Self {
        HistogramCollector {
            producer: Producer::new(),
            desc: Desc::new(
                "grpc_compio_otel_histogram_collector".to_owned(),
                "nanometer's histograms, from grpc-compio-otel's HistogramCollector".to_owned(),
                Vec::new(),
                std::collections::HashMap::new(),
            )
            .expect("a valid name and no labels"),
        }
    }
}

impl Default for HistogramCollector {
    fn default() -> Self {
        HistogramCollector::new()
    }
}

impl Collector for HistogramCollector {
    /// One descriptor naming the collector, not its families: they come and
    /// go with the histograms. A registry tells collectors apart by their
    /// descriptors, and one without any would clash with another such, as
    /// the exporter's is.
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        // The producer can't fail: it reads nanometer's registry.
        let Ok(scopes) = self.producer.produce() else {
            return Vec::new(); // coverage: unreachable (nanometer's producer never fails)
        };
        let mut families = Vec::new();
        for scope in &scopes {
            // The scope's name, and its version when it has one, as the exporter.
            let mut scope_labels = vec![label("otel_scope_name", scope.scope().name())];
            if let Some(version) = scope.scope().version().filter(|v| !v.is_empty()) {
                scope_labels.push(label("otel_scope_version", version));
            }
            for metric in scope.metrics() {
                let mut metrics = Vec::new();
                match metric.data() {
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                        for point in histogram.data_points() {
                            metrics.push(histogram_metric(point, point.sum(), &scope_labels));
                        }
                    }
                    AggregatedMetrics::U64(MetricData::Histogram(histogram)) => {
                        for point in histogram.data_points() {
                            metrics.push(histogram_metric(
                                point,
                                point.sum() as f64,
                                &scope_labels,
                            ));
                        }
                    }
                    _ => continue, // coverage: unreachable (the producer gives histograms only)
                }
                let mut family = MetricFamily::default();
                family.set_name(family_name(metric.name(), metric.unit()));
                family.set_help(metric.description().to_owned());
                family.set_field_type(MetricType::HISTOGRAM);
                family.set_metric(metrics);
                families.push(family);
            }
        }
        families
    }
}

/// One series: cumulative buckets over the finite bounds (the encoder adds
/// `+Inf` from the count), its labels, then the scope's.
fn histogram_metric<T>(point: &HistogramDataPoint<T>, sum: f64, scope: &[LabelPair]) -> Metric {
    let mut cumulative = 0;
    let buckets = point
        .bounds()
        .zip(point.bucket_counts())
        .map(|(bound, count)| {
            cumulative += count;
            let mut bucket = Bucket::default();
            bucket.set_upper_bound(bound);
            bucket.set_cumulative_count(cumulative);
            bucket
        })
        .collect();
    let mut histogram = Histogram::default();
    histogram.set_sample_count(point.count());
    histogram.set_sample_sum(sum);
    histogram.set_bucket(buckets);
    let mut labels: Vec<LabelPair> = point.attributes().map(attribute_label).collect();
    labels.extend_from_slice(scope);
    let mut metric = Metric::default();
    metric.set_label(labels);
    metric.set_histogram(histogram);
    metric
}

fn attribute_label(attribute: &KeyValue) -> LabelPair {
    label(&sanitize(attribute.key.as_str()), &attribute.value.as_str())
}

fn label(name: &str, value: &str) -> LabelPair {
    let mut pair = LabelPair::default();
    pair.set_name(name.to_owned());
    pair.set_value(value.to_owned());
    pair
}

/// The Prometheus name of a histogram: `name` with the characters
/// Prometheus doesn't allow made `_`, and its unit as a suffix
/// (`grpc.server.call.duration` in `s` is `grpc_server_call_duration_seconds`).
pub(crate) fn family_name(name: &str, unit: &str) -> String {
    let mut family = sanitize(name);
    let suffix = match unit {
        "s" => "seconds",
        "ms" => "milliseconds",
        "By" => "bytes",
        _ => "", // annotations such as `{call}` add nothing
    };
    if !suffix.is_empty() && !family.ends_with(suffix) {
        family.push('_');
        family.push_str(suffix);
    }
    family
}

/// `name` with each character outside `[a-zA-Z0-9_:]` made `_`.
fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == ':' {
                c
            } else {
                '_'
            }
        })
        .collect()
}
