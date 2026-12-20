//! Metrics outside calls: an OpenTelemetry
//! [`MetricsRecorder`](grpc_compio::metrics::MetricsRecorder) for the
//! metrics of [`grpc_compio::metrics::registry`] (gRFC A78's pick_first,
//! weighted_round_robin and xDS client metrics).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use grpc_compio::metrics::{InstrumentKind, MetricDescriptor, MetricsRecorder, registry};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};

/// Records the metrics grpc-compio's load-balancing policies and xDS client
/// record outside calls ([gRFC A79]), into OpenTelemetry instruments of the
/// names, units and labels [gRFC A78] gives them:
///
/// | Instrument | Kind | Unit | Labels |
/// |---|---|---|---|
/// | `grpc.lb.wrr.rr_fallback` | counter | `{update}` | `grpc.target`, `grpc.lb.locality` (optional) |
/// | `grpc.lb.wrr.endpoint_weight_not_yet_usable` | counter | `{endpoint}` | `grpc.target`, `grpc.lb.locality` (optional) |
/// | `grpc.lb.wrr.endpoint_weight_stale` | counter | `{endpoint}` | `grpc.target`, `grpc.lb.locality` (optional) |
/// | `grpc.lb.wrr.endpoint_weights` | histogram | `{weight}` | `grpc.target`, `grpc.lb.locality` (optional) |
/// | `grpc.lb.pick_first.disconnections` | counter | `{disconnection}` | `grpc.target` |
/// | `grpc.lb.pick_first.connection_attempts_succeeded` | counter | `{attempt}` | `grpc.target` |
/// | `grpc.lb.pick_first.connection_attempts_failed` | counter | `{attempt}` | `grpc.target` |
/// | `grpc.xds_client.connected` | gauge | `{bool}` | `grpc.target`, `grpc.xds.server` |
/// | `grpc.xds_client.server_failure` | counter | `{failure}` | `grpc.target`, `grpc.xds.server` |
/// | `grpc.xds_client.resource_updates_valid` | counter | `{resource}` | `grpc.target`, `grpc.xds.server`, `grpc.xds.resource_type` |
/// | `grpc.xds_client.resource_updates_invalid` | counter | `{resource}` | `grpc.target`, `grpc.xds.server`, `grpc.xds.resource_type` |
/// | `grpc.xds_client.resources` | gauge | `{resource}` | `grpc.target`, `grpc.xds.authority`, `grpc.xds.cache_state`, `grpc.xds.resource_type` |
///
/// They are all experimental, so off by default: enable the ones to record
/// by name ([`OtelMetricsBuilder::enable_metrics`]). Optional labels are
/// recorded only when asked for ([`OtelMetricsBuilder::optional_labels`]).
///
/// One recorder serves every core (it is `Send + Sync` and cheap to clone):
/// give it to the endpoints channels are made from and to the xDS client.
///
/// ```no_run
/// use std::sync::Arc;
///
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_otel::OtelMetrics;
///
/// let meter = opentelemetry::global::meter("grpc-compio");
/// let metrics = OtelMetrics::builder()
///     .enable_metrics([
///         "grpc.lb.pick_first.connection_attempts_succeeded",
///         "grpc.lb.pick_first.connection_attempts_failed",
///         "grpc.lb.pick_first.disconnections",
///     ])
///     .build(&meter);
/// let channel = Endpoint::from_static("http://[::1]:50051")
///     .metrics_recorder(Arc::new(metrics))
///     .connect_lazy();
/// ```
///
/// [gRFC A78]: https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md
/// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
#[derive(Clone)]
pub struct OtelMetrics {
    instruments: Arc<HashMap<&'static str, Recorded>>,
}

/// An enabled metric: its instrument and which optional labels it keeps.
struct Recorded {
    descriptor: &'static MetricDescriptor,
    instrument: Instrument,
    /// Per optional label of the descriptor, whether it is recorded.
    optional: Vec<bool>,
}

enum Instrument {
    Counter(Counter<u64>),
    Histogram(Histogram<f64>),
    Gauge(Gauge<i64>),
}

/// Which metrics an [`OtelMetrics`] records, and with which optional labels.
#[derive(Debug, Clone, Default)]
pub struct OtelMetricsBuilder {
    enabled: BTreeSet<String>,
    disabled: BTreeSet<String>,
    disable_all: bool,
    optional_labels: BTreeSet<String>,
}

impl OtelMetricsBuilder {
    /// Records the metrics `names`, whether on by default or not.
    pub fn enable_metrics<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for name in names {
            let name = name.into();
            self.disabled.remove(&name);
            self.enabled.insert(name);
        }
        self
    }

    /// Doesn't record the metrics `names`.
    pub fn disable_metrics<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for name in names {
            let name = name.into();
            self.enabled.remove(&name);
            self.disabled.insert(name);
        }
        self
    }

    /// Records no metric but those enabled after this.
    pub fn disable_all_metrics(mut self) -> Self {
        self.disable_all = true;
        self.enabled.clear();
        self
    }

    /// Records the optional labels `names` (such as `grpc.lb.locality`) on
    /// every metric that has them.
    pub fn optional_labels<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.optional_labels
            .extend(names.into_iter().map(Into::into));
        self
    }

    fn is_enabled(&self, descriptor: &MetricDescriptor) -> bool {
        if self.enabled.contains(descriptor.name) {
            return true;
        }
        !self.disable_all
            && !self.disabled.contains(descriptor.name)
            && descriptor.enabled_by_default
    }

    /// Creates the instruments of the enabled metrics in `meter`.
    pub fn build(&self, meter: &Meter) -> OtelMetrics {
        let mut instruments = HashMap::new();
        for descriptor in registry() {
            if !self.is_enabled(descriptor) {
                continue;
            }
            let (name, description, unit) =
                (descriptor.name, descriptor.description, descriptor.unit);
            let instrument = match descriptor.kind {
                InstrumentKind::Counter => Instrument::Counter(
                    meter
                        .u64_counter(name)
                        .with_description(description)
                        .with_unit(unit)
                        .build(),
                ),
                InstrumentKind::Histogram => Instrument::Histogram(
                    meter
                        .f64_histogram(name)
                        .with_description(description)
                        .with_unit(unit)
                        .build(),
                ),
                InstrumentKind::Gauge => Instrument::Gauge(
                    meter
                        .i64_gauge(name)
                        .with_description(description)
                        .with_unit(unit)
                        .build(),
                ),
                // A kind this version doesn't know: not recorded.
                _ => continue, // coverage: unreachable (no other kind; non_exhaustive)
            };
            let optional = descriptor
                .optional_labels
                .iter()
                .map(|label| self.optional_labels.contains(*label))
                .collect();
            instruments.insert(
                name,
                Recorded {
                    descriptor,
                    instrument,
                    optional,
                },
            );
        }
        OtelMetrics {
            instruments: Arc::new(instruments),
        }
    }
}

impl OtelMetrics {
    /// Which metrics to record, and how: none of gRFC A78's until enabled.
    pub fn builder() -> OtelMetricsBuilder {
        OtelMetricsBuilder::default()
    }

    /// Whether it records the metric `name`.
    pub fn is_enabled(&self, name: &str) -> bool {
        self.instruments.contains_key(name)
    }

    /// The instrument of `metric` and the attributes of a recording, if
    /// `metric` is enabled.
    fn attributes(
        &self,
        metric: &MetricDescriptor,
        labels: &[&str],
        optional_labels: &[&str],
    ) -> Option<(&Instrument, Vec<KeyValue>)> {
        let recorded = self.instruments.get(metric.name)?;
        let descriptor = recorded.descriptor;
        let mut attributes = Vec::with_capacity(labels.len() + optional_labels.len());
        for (key, value) in descriptor.labels.iter().zip(labels) {
            attributes.push(KeyValue::new(*key, (*value).to_owned()));
        }
        let optional = descriptor.optional_labels.iter().zip(&recorded.optional);
        for ((key, keep), value) in optional.zip(optional_labels) {
            if *keep {
                attributes.push(KeyValue::new(*key, (*value).to_owned()));
            }
        }
        Some((&recorded.instrument, attributes))
    }
}

impl MetricsRecorder for OtelMetrics {
    fn add_counter(
        &self,
        metric: &MetricDescriptor,
        value: u64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some((Instrument::Counter(c), attributes)) =
            self.attributes(metric, labels, optional_labels)
        {
            c.add(value, &attributes);
        }
    }

    fn record_histogram(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some((Instrument::Histogram(h), attributes)) =
            self.attributes(metric, labels, optional_labels)
        {
            h.record(value, &attributes);
        }
    }

    fn record_gauge(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some((Instrument::Gauge(g), attributes)) =
            self.attributes(metric, labels, optional_labels)
        {
            g.record(value, &attributes);
        }
    }
}

impl fmt::Debug for OtelMetrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut enabled: Vec<&str> = self.instruments.keys().copied().collect();
        enabled.sort_unstable();
        f.debug_struct("OtelMetrics")
            .field("enabled", &enabled)
            .finish()
    }
}
