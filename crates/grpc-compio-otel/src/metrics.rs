//! Metrics outside calls: an OpenTelemetry
//! [`MetricsRecorder`](grpc_compio::metrics::MetricsRecorder) for the
//! metrics of [`grpc_compio::metrics::registry`] (gRFC A78's pick_first,
//! weighted_round_robin and xDS client metrics, A91's and A94's).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use grpc_compio::metrics::{
    CallbackId, CallbackReporter, InstrumentKind, MetricDescriptor, MetricsCallback,
    MetricsRecorder, registry,
};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{
    AsyncInstrument, Counter, Gauge, Histogram, Meter, MeterProvider, ObservableGauge,
    UpDownCounter,
};

/// Records the metrics grpc-compio's load-balancing policies, subchannels
/// and xDS client record outside calls ([gRFC A79]), into OpenTelemetry
/// instruments of the names, units and labels [gRFC A78], A80, A91, A94 and
/// A118 give them, and those other components [registered](grpc_compio::metrics::register_metric):
///
/// | Instrument | Kind | Unit | Labels |
/// |---|---|---|---|
/// | `grpc.lb.wrr.rr_fallback` | counter | `{update}` | `grpc.target`, `grpc.lb.locality` (optional), `grpc.lb.backend_service` (optional) |
/// | `grpc.lb.wrr.endpoint_weight_not_yet_usable` | counter | `{endpoint}` | `grpc.target`, `grpc.lb.locality` (optional), `grpc.lb.backend_service` (optional) |
/// | `grpc.lb.wrr.endpoint_weight_stale` | counter | `{endpoint}` | `grpc.target`, `grpc.lb.locality` (optional), `grpc.lb.backend_service` (optional) |
/// | `grpc.lb.wrr.endpoint_weights` | histogram | `{weight}` | `grpc.target`, `grpc.lb.locality` (optional), `grpc.lb.backend_service` (optional) |
/// | `grpc.lb.pick_first.disconnections` | counter | `{disconnection}` | `grpc.target` |
/// | `grpc.lb.pick_first.connection_attempts_succeeded` | counter | `{attempt}` | `grpc.target` |
/// | `grpc.lb.pick_first.connection_attempts_failed` | counter | `{attempt}` | `grpc.target` |
/// | `grpc.subchannel.disconnections` | counter | `{disconnection}` | `grpc.target`, `grpc.lb.backend_service`, `grpc.lb.locality`, `grpc.disconnect_error` (optional) |
/// | `grpc.subchannel.connection_attempts_succeeded` | counter | `{attempt}` | `grpc.target`, `grpc.lb.backend_service`, `grpc.lb.locality` (optional) |
/// | `grpc.subchannel.connection_attempts_failed` | counter | `{attempt}` | `grpc.target`, `grpc.lb.backend_service`, `grpc.lb.locality` (optional) |
/// | `grpc.subchannel.open_connections` | up/down counter | `{connection}` | `grpc.target`, `grpc.security_level`, `grpc.lb.backend_service`, `grpc.lb.locality` (optional) |
/// | `grpc.lb.outlier_detection.ejections_enforced` | counter | `{ejection}` | `grpc.target`, `grpc.lb.outlier_detection.detection_method`, `grpc.lb.backend_service` (optional) |
/// | `grpc.lb.outlier_detection.ejections_unenforced` | counter | `{ejection}` | `grpc.target`, `grpc.lb.outlier_detection.detection_method`, `grpc.lb.outlier_detection.unenforced_reason`, `grpc.lb.backend_service` (optional) |
/// | `grpc.client.tls.handshakes` | counter | `{handshake}` | `grpc.target`, `grpc.tls.handshake.result`, `grpc.tls.handshake.resumed`, `grpc.lb.locality`, `grpc.lb.backend_service` (optional) |
/// | `grpc.server.tls.handshakes` | counter | `{handshake}` | `grpc.tls.handshake.result`, `grpc.tls.handshake.resumed` (optional) |
/// | `grpc.tcp.*` (gRFC A80: connections, reads and writes; on Linux, `TCP_INFO`) | counters, histograms, `connection_count` up/down | | `network.local.address`, `network.local.port`, `network.peer.address`, `network.peer.port` (optional) |
/// | `grpc.xds_client.connected` | callback gauge | `{bool}` | `grpc.target`, `grpc.xds.server` |
/// | `grpc.xds_client.server_failure` | counter | `{failure}` | `grpc.target`, `grpc.xds.server` |
/// | `grpc.xds_client.resource_updates_valid` | counter | `{resource}` | `grpc.target`, `grpc.xds.server`, `grpc.xds.resource_type` |
/// | `grpc.xds_client.resource_updates_invalid` | counter | `{resource}` | `grpc.target`, `grpc.xds.server`, `grpc.xds.resource_type` |
/// | `grpc.xds_client.resources` | callback gauge | `{resource}` | `grpc.target`, `grpc.xds.authority`, `grpc.xds.cache_state`, `grpc.xds.resource_type` |
///
/// They are all experimental, so off by default: enable the ones to record
/// by name ([`OtelMetricsBuilder::enable_metrics`]). Optional labels are
/// recorded only when asked for ([`OtelMetricsBuilder::optional_labels`]).
///
/// One recorder serves every slot (it is `Send + Sync` and cheap to clone):
/// give it to the endpoints channels are made from and to the xDS client.
///
/// ```no_run
/// use std::sync::Arc;
///
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_otel::OtelMetrics;
///
/// let provider = opentelemetry::global::meter_provider();
/// let metrics = OtelMetrics::builder()
///     .enable_metrics([
///         "grpc.lb.pick_first.connection_attempts_succeeded",
///         "grpc.lb.pick_first.connection_attempts_failed",
///         "grpc.lb.pick_first.disconnections",
///     ])
///     .build(&*provider);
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
    callbacks: Callbacks,
    /// The meter it was built in, for instruments added later
    /// ([`per_slot`](Self::per_slot)).
    pub(crate) meter: Meter,
    /// Callback instruments added later, held so their callbacks stay
    /// registered.
    pub(crate) held: Held,
}

/// Instruments [`OtelMetrics`] holds, never reads.
// Added when slots are given, never on a call's path: a lock is
// fine.
#[allow(clippy::disallowed_types)]
pub(crate) type Held = Arc<Mutex<Vec<Box<dyn std::any::Any + Send + Sync>>>>;

/// The registered callbacks (gRFC A79), which the callback gauges run when
/// the meter collects.
// Registered when a channel or xDS client starts, read at each collection,
// never on a call's path: a lock is fine.
#[allow(clippy::disallowed_types)]
type Callbacks = Arc<Mutex<Vec<(CallbackId, Arc<MetricsCallback>)>>>;

/// An enabled metric: its instrument and which labels it records.
struct Recorded {
    labeling: Arc<Labeling>,
    instrument: Instrument,
}

/// A metric's labels, and which of its optional labels are recorded.
struct Labeling {
    descriptor: &'static MetricDescriptor,
    /// Per optional label of the descriptor, whether it is recorded.
    optional: Vec<bool>,
}

impl Labeling {
    fn attributes(&self, labels: &[&str], optional_labels: &[&str]) -> Vec<KeyValue> {
        let descriptor = self.descriptor;
        let mut attributes = Vec::with_capacity(labels.len() + optional_labels.len());
        for (key, value) in descriptor.labels.iter().zip(labels) {
            attributes.push(KeyValue::new(*key, (*value).to_owned()));
        }
        let optional = descriptor.optional_labels.iter().zip(&self.optional);
        for ((key, keep), value) in optional.zip(optional_labels) {
            if *keep {
                attributes.push(KeyValue::new(*key, (*value).to_owned()));
            }
        }
        attributes
    }
}

enum Instrument {
    Counter(Counter<u64>),
    Histogram(Histogram<f64>),
    Gauge(Gauge<i64>),
    UpDownCounter(UpDownCounter<i64>),
    /// Held, never read, so the callback stays registered with the meter.
    CallbackGauge {
        _registration: ObservableGauge<i64>,
    },
}

/// Observes what callbacks report for one callback gauge.
struct Observing<'a> {
    labeling: &'a Labeling,
    observer: &'a dyn AsyncInstrument<i64>,
}

impl CallbackReporter for Observing<'_> {
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if metric.name == self.labeling.descriptor.name {
            let attributes = self.labeling.attributes(labels, optional_labels);
            self.observer.observe(value, &attributes);
        }
    }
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

    /// Creates the instruments of the enabled metrics in `provider`'s
    /// meter of scope `grpc-compio`, with this crate's version.
    pub fn build<P: MeterProvider + ?Sized>(&self, provider: &P) -> OtelMetrics {
        let meter = &crate::attributes::meter(provider);
        let mut instruments = HashMap::new();
        let callbacks = Callbacks::default();
        for descriptor in registry() {
            if !self.is_enabled(descriptor) {
                continue;
            }
            let (name, description, unit) =
                (descriptor.name, descriptor.description, descriptor.unit);
            let optional = descriptor
                .optional_labels
                .iter()
                .map(|label| self.optional_labels.contains(*label))
                .collect();
            let labeling = Arc::new(Labeling {
                descriptor,
                optional,
            });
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
                InstrumentKind::UpDownCounter => Instrument::UpDownCounter(
                    meter
                        .i64_up_down_counter(name)
                        .with_description(description)
                        .with_unit(unit)
                        .build(),
                ),
                InstrumentKind::CallbackGauge => {
                    let (labeling, callbacks) = (labeling.clone(), callbacks.clone());
                    Instrument::CallbackGauge {
                        _registration: meter
                            .i64_observable_gauge(name)
                            .with_description(description)
                            .with_unit(unit)
                            .with_callback(move |observer| observe(&labeling, &callbacks, observer))
                            .build(),
                    }
                }
                // A kind this version doesn't know: not recorded.
                _ => continue, // coverage: unreachable (no other kind; non_exhaustive)
            };
            instruments.insert(
                name,
                Recorded {
                    labeling,
                    instrument,
                },
            );
        }
        OtelMetrics {
            instruments: Arc::new(instruments),
            callbacks,
            meter: meter.clone(),
            held: Held::default(),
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
        let attributes = recorded.labeling.attributes(labels, optional_labels);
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

    fn add_up_down_counter(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some((Instrument::UpDownCounter(c), attributes)) =
            self.attributes(metric, labels, optional_labels)
        {
            c.add(value, &attributes);
        }
    }

    fn register_callback(&self, id: CallbackId, callback: Arc<MetricsCallback>) {
        // Only callbacks for a gauge it records.
        if callback.metrics().iter().any(|m| self.is_enabled(m.name)) {
            lock(&self.callbacks).push((id, callback));
        }
    }

    fn unregister_callback(&self, id: CallbackId) {
        lock(&self.callbacks).retain(|(i, _)| *i != id);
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

#[allow(clippy::disallowed_types)]
fn lock(
    callbacks: &Callbacks,
) -> std::sync::MutexGuard<'_, Vec<(CallbackId, Arc<MetricsCallback>)>> {
    callbacks.lock().unwrap_or_else(|e| e.into_inner())
}

/// Runs the callbacks that report the callback gauge of `labeling` into
/// `observer`, as the meter collects.
fn observe(labeling: &Labeling, callbacks: &Callbacks, observer: &dyn AsyncInstrument<i64>) {
    // Run them unlocked: a callback may register or unregister another.
    let callbacks: Vec<Arc<MetricsCallback>> = lock(callbacks)
        .iter()
        .filter(|(_, c)| {
            c.metrics()
                .iter()
                .any(|m| m.name == labeling.descriptor.name)
        })
        .map(|(_, c)| c.clone())
        .collect();
    let mut observing = Observing { labeling, observer };
    for callback in callbacks {
        callback.run(&mut observing);
    }
}

/// Keeps `instruments` alive in `held`, so their callbacks stay registered.
#[allow(clippy::disallowed_types)]
pub(crate) fn hold(
    held: &Held,
    instruments: impl IntoIterator<Item = Box<dyn std::any::Any + Send + Sync>>,
) {
    let mut held = held.lock().unwrap_or_else(|e| e.into_inner());
    held.extend(instruments);
}
