//! OpenTelemetry metrics as Prometheus text (exposition format 0.0.4),
//! sorted so the same metrics always render the same way.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics};

/// The attribute that names a core (#199), `grpc_core` in Prometheus.
pub(super) const CORE_ATTRIBUTE: &str = crate::attributes::CORE;

/// A metric family, by its Prometheus name.
#[derive(Debug)]
struct Family {
    help: String,
    kind: Kind,
    /// Samples by their sorted labels.
    samples: BTreeMap<Labels, Value>,
}

/// The labels of a sample, sorted by name.
type Labels = Vec<(String, String)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        }
    }
}

#[derive(Clone, Debug)]
enum Value {
    Number(f64),
    Histogram {
        bounds: Vec<f64>,
        /// Per bucket, not cumulative; one more than `bounds`.
        counts: Vec<u64>,
        sum: f64,
        count: u64,
    },
}

impl Value {
    /// Adds `other` to this value; `false` when they can't be added
    /// (histograms with different bounds).
    fn add(&mut self, other: &Value) -> bool {
        match (self, other) {
            (Value::Number(a), Value::Number(b)) => {
                *a += b;
                true
            }
            (
                Value::Histogram {
                    bounds,
                    counts,
                    sum,
                    count,
                },
                Value::Histogram {
                    bounds: other_bounds,
                    counts: other_counts,
                    sum: other_sum,
                    count: other_count,
                },
            ) if bounds == other_bounds && counts.len() == other_counts.len() => {
                for (a, b) in counts.iter_mut().zip(other_counts) {
                    *a += b;
                }
                *sum += other_sum;
                *count += other_count;
                true
            }
            // coverage: unreachable (a family's samples are all of its kind)
            _ => false,
        }
    }
}

/// What to render.
#[derive(Debug, Default)]
pub(super) struct Selection<'a> {
    /// Only these families (Prometheus names); all when empty.
    pub(super) names: &'a [String],
    /// Keep the `grpc.core` label everywhere; otherwise series that differ
    /// only in it are summed, except the per-core metrics themselves.
    pub(super) per_core: bool,
}

/// `metrics` as Prometheus text.
pub(super) fn render(metrics: &ResourceMetrics, selection: &Selection<'_>) -> String {
    let mut families: BTreeMap<String, Family> = BTreeMap::new();
    for scope in metrics.scope_metrics() {
        for metric in scope.metrics() {
            add_metric(&mut families, metric, selection.per_core);
        }
    }
    let mut out = String::new();
    for (name, family) in &families {
        if !selection.names.is_empty() && !selection.names.iter().any(|wanted| wanted == name) {
            continue;
        }
        write_family(&mut out, name, family);
    }
    out
}

/// Adds `metric`'s points to their family.
fn add_metric(families: &mut BTreeMap<String, Family>, metric: &Metric, per_core: bool) {
    let Some((kind, points)) = points(metric.data()) else {
        return;
    };
    let mut name = metric_name(metric.name(), metric.unit());
    if kind == Kind::Counter {
        name.push_str("_total");
    }
    // The per-core metrics keep their core whatever the scrape asks.
    let keep_core = per_core
        || metric.name().starts_with("grpc.server.core.")
        || metric.name() == "grpc.core.info";
    let family = families.entry(name).or_insert_with(|| Family {
        help: metric.description().to_owned(),
        kind,
        samples: BTreeMap::new(),
    });
    // A name two instruments share as different kinds keeps the first.
    if family.kind != kind {
        return;
    }
    for (attributes, value) in points {
        let mut labels: Labels = attributes
            .filter(|kv| keep_core || kv.key.as_str() != CORE_ATTRIBUTE)
            .map(|kv| (label_name(kv.key.as_str()), kv.value.as_str().into_owned()))
            .collect();
        labels.sort();
        labels.dedup_by(|a, b| a.0 == b.0);
        match family.samples.get_mut(&labels) {
            Some(existing) => {
                // Histograms whose bounds differ stay apart, with the core.
                if !existing.add(&value) {
                    // coverage: unreachable (one instrument's points share their bounds)
                    continue;
                }
            }
            None => {
                family.samples.insert(labels, value);
            }
        }
    }
}

/// A metric's kind and points: attributes and value.
#[allow(clippy::type_complexity, reason = "one boxed iterator per metric kind")]
fn points(
    data: &AggregatedMetrics,
) -> Option<(Kind, Vec<(Box<dyn Iterator<Item = &KeyValue> + '_>, Value)>)> {
    match data {
        AggregatedMetrics::F64(data) => typed_points(data, |v| v),
        AggregatedMetrics::U64(data) => typed_points(data, |v| v as f64),
        AggregatedMetrics::I64(data) => typed_points(data, |v| v as f64),
    }
}

#[allow(clippy::type_complexity, reason = "one boxed iterator per metric kind")]
fn typed_points<T: Copy>(
    data: &MetricData<T>,
    to_f64: impl Fn(T) -> f64,
) -> Option<(Kind, Vec<(Box<dyn Iterator<Item = &KeyValue> + '_>, Value)>)> {
    Some(match data {
        MetricData::Gauge(gauge) => (
            Kind::Gauge,
            gauge
                .data_points()
                .map(|point| {
                    let attributes: Box<dyn Iterator<Item = &KeyValue>> =
                        Box::new(point.attributes());
                    (attributes, Value::Number(to_f64(point.value())))
                })
                .collect(),
        ),
        MetricData::Sum(sum) => (
            if sum.is_monotonic() {
                Kind::Counter
            } else {
                Kind::Gauge
            },
            sum.data_points()
                .map(|point| {
                    let attributes: Box<dyn Iterator<Item = &KeyValue>> =
                        Box::new(point.attributes());
                    (attributes, Value::Number(to_f64(point.value())))
                })
                .collect(),
        ),
        MetricData::Histogram(histogram) => (
            Kind::Histogram,
            histogram
                .data_points()
                .map(|point| {
                    let attributes: Box<dyn Iterator<Item = &KeyValue>> =
                        Box::new(point.attributes());
                    let value = Value::Histogram {
                        bounds: point.bounds().collect(),
                        counts: point.bucket_counts().collect(),
                        sum: to_f64(point.sum()),
                        count: point.count(),
                    };
                    (attributes, value)
                })
                .collect(),
        ),
        // Not configured by grpc-compio; Prometheus text has no such type.
        MetricData::ExponentialHistogram(_) => return None,
    })
}

/// The Prometheus name of an OpenTelemetry metric: characters Prometheus
/// doesn't allow become `_`, and the unit is appended (`s` as
/// `_seconds`, `By` as `_bytes`), as OpenTelemetry's Prometheus
/// compatibility rules say.
pub(super) fn metric_name(name: &str, unit: &str) -> String {
    let mut out = sanitize(name, true);
    let unit = match unit {
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        "By" => "bytes",
        "" | "1" => "",
        // Annotations such as `{call}` aren't units.
        unit if unit.starts_with('{') => "",
        unit => return with_suffix(out, &sanitize(unit, true)),
    };
    if !unit.is_empty() {
        out = with_suffix(out, unit);
    }
    out
}

fn with_suffix(name: String, unit: &str) -> String {
    if unit.is_empty() || name.ends_with(&format!("_{unit}")) {
        name
    } else {
        format!("{name}_{unit}")
    }
}

/// A Prometheus label name: `[a-zA-Z_][a-zA-Z0-9_]*`.
pub(super) fn label_name(key: &str) -> String {
    sanitize(key, false)
}

/// `text` with every character a name can't hold replaced by `_` (`:` is
/// allowed in metric names only), and a leading digit prefixed with `_`.
fn sanitize(text: &str, metric: bool) -> String {
    let mut out: String = text
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || (metric && c == ':') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

/// A label value, escaped: `\`, `"` and line feeds.
pub(super) fn escape_label_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// HELP text, escaped: `\` and line feeds.
pub(super) fn escape_help(help: &str) -> String {
    help.replace('\\', "\\\\").replace('\n', "\\n")
}

/// A sample value as Prometheus writes it.
pub(super) fn number(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "+Inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        format!("{value}")
    }
}

fn write_labels(out: &mut String, labels: &[(String, String)], extra: Option<(&str, &str)>) {
    let mut all = labels
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .chain(extra)
        .peekable();
    if all.peek().is_none() {
        return;
    }
    out.push('{');
    for (index, (name, value)) in all.enumerate() {
        if index > 0 {
            out.push(',');
        }
        let _ = write!(out, "{name}=\"{}\"", escape_label_value(value));
    }
    out.push('}');
}

fn write_family(out: &mut String, name: &str, family: &Family) {
    if !family.help.is_empty() {
        let _ = writeln!(out, "# HELP {name} {}", escape_help(&family.help));
    }
    let _ = writeln!(out, "# TYPE {name} {}", family.kind.name());
    for (labels, value) in &family.samples {
        match value {
            Value::Number(value) => {
                out.push_str(name);
                write_labels(out, labels, None);
                let _ = writeln!(out, " {}", number(*value));
            }
            Value::Histogram {
                bounds,
                counts,
                sum,
                count,
            } => {
                let mut cumulative = 0;
                for (index, bucket) in counts.iter().enumerate() {
                    cumulative += bucket;
                    let le = bounds.get(index).map_or("+Inf".to_owned(), |b| number(*b));
                    let _ = write!(out, "{name}_bucket");
                    write_labels(out, labels, Some(("le", &le)));
                    let _ = writeln!(out, " {cumulative}");
                }
                let _ = write!(out, "{name}_sum");
                write_labels(out, labels, None);
                let _ = writeln!(out, " {}", number(*sum));
                let _ = write!(out, "{name}_count");
                write_labels(out, labels, None);
                let _ = writeln!(out, " {count}");
            }
        }
    }
}
