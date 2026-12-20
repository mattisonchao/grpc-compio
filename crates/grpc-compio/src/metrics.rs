//! Metrics that aren't per call ([gRFC A79]): what load-balancing policies
//! and the xDS client record about themselves, such as the
//! `weighted_round_robin`, `pick_first` and xDS client metrics of
//! [gRFC A78].
//!
//! - Every such metric is described once, in a [`MetricDescriptor`]: its
//!   name, unit, kind, labels and whether it is on by default. The
//!   descriptors grpc-compio records are listed by [`registry`]; a stats
//!   plugin reads them to create its instruments.
//! - Components record through a [`MetricsRecorder`], a stats plugin's
//!   implementation (`grpc-compio-otel`'s `OtelMetrics` records into
//!   OpenTelemetry). A channel takes one from its endpoint
//!   ([`Endpoint::metrics_recorder`](crate::client::Endpoint::metrics_recorder));
//!   the xDS client from its builder.
//! - Each recording gives the values of the descriptor's labels, in order,
//!   and of its optional labels, which the plugin keeps only when it was
//!   configured to.
//!
//! None of this is on the call path: policies record when their state
//! changes (a scheduler update, a lost connection), the xDS client when a
//! response or a stream failure arrives.
//!
//! Every metric of gRFC A78 is experimental, so off by default: a plugin
//! records it only when enabled by name.
//!
//! [gRFC A78]: https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md
//! [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md

use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

/// The label naming the channel's target (`grpc.target`), on every metric
/// of gRFC A78. A server's xDS client records `#server`.
pub const TARGET: &str = "grpc.target";
/// The optional label naming the locality calls go to (`grpc.lb.locality`),
/// as `{region=..., zone=..., sub_zone=...}`, or empty when unknown.
pub const LOCALITY: &str = "grpc.lb.locality";
/// The label naming an xDS server by its URI (`grpc.xds.server`).
pub const XDS_SERVER: &str = "grpc.xds.server";
/// The label naming an xDS authority (`grpc.xds.authority`); `#old` for
/// resource names that aren't `xdstp:` names.
pub const XDS_AUTHORITY: &str = "grpc.xds.authority";
/// The label naming an xDS resource type (`grpc.xds.resource_type`), as
/// `envoy.config.listener.v3.Listener`.
pub const XDS_RESOURCE_TYPE: &str = "grpc.xds.resource_type";
/// The label telling where a cached xDS resource stands
/// (`grpc.xds.cache_state`): `requested`, `does_not_exist`, `acked`,
/// `nacked` or `nacked_but_cached`.
pub const XDS_CACHE_STATE: &str = "grpc.xds.cache_state";
/// The optional label naming the backend service calls go to
/// (`grpc.lb.backend_service`, [gRFC A89]): the xDS cluster's name, or
/// empty when unknown.
///
/// [gRFC A89]: https://github.com/grpc/proposal/blob/master/A89-backend-service-metric-label.md
pub const BACKEND_SERVICE: &str = "grpc.lb.backend_service";
/// The label naming how outlier detection found an outlier
/// (`grpc.lb.outlier_detection.detection_method`): `success_rate` or
/// `failure_percentage`.
pub const OUTLIER_DETECTION_METHOD: &str = "grpc.lb.outlier_detection.detection_method";
/// The label naming why outlier detection didn't eject an outlier
/// (`grpc.lb.outlier_detection.unenforced_reason`): `enforcement_percentage`
/// or `max_ejection_overflow`.
pub const OUTLIER_UNENFORCED_REASON: &str = "grpc.lb.outlier_detection.unenforced_reason";
/// The optional label telling why a connection ended
/// (`grpc.disconnect_error`, gRFC A94): `GOAWAY <ERROR_CODE>` (as
/// `GOAWAY NO_ERROR`), `subchannel shutdown`, `connection reset`,
/// `connection timed out` (keep-alive too), `connection aborted`,
/// `socket error` or `unknown`.
pub const DISCONNECT_ERROR: &str = "grpc.disconnect_error";

/// What kind of instrument a metric is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InstrumentKind {
    /// A counter of `u64`s, which only goes up.
    Counter,
    /// A histogram of `f64`s.
    Histogram,
    /// A gauge of `i64`s: the latest value recorded for a set of labels.
    Gauge,
}

/// Describes one metric: what a stats plugin needs to create its
/// instrument and to record into it.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricDescriptor {
    /// Its name, as `grpc.lb.wrr.rr_fallback`.
    pub name: &'static str,
    /// What it counts or measures.
    pub description: &'static str,
    /// Its unit, in OpenTelemetry's notation (`{update}`, `s`, `By`).
    pub unit: &'static str,
    /// The instrument.
    pub kind: InstrumentKind,
    /// The labels every recording gives, in order.
    pub labels: &'static [&'static str],
    /// The labels every recording gives too, which a plugin records only
    /// when configured to.
    pub optional_labels: &'static [&'static str],
    /// Whether a plugin records it unless told otherwise. Experimental
    /// metrics (all of gRFC A78's) are off by default.
    pub enabled_by_default: bool,
}

const fn experimental(
    name: &'static str,
    description: &'static str,
    unit: &'static str,
    kind: InstrumentKind,
    labels: &'static [&'static str],
    optional_labels: &'static [&'static str],
) -> MetricDescriptor {
    MetricDescriptor {
        name,
        description,
        unit,
        kind,
        labels,
        optional_labels,
        enabled_by_default: false,
    }
}

/// `grpc.lb.wrr.rr_fallback`: scheduler updates in which too few endpoints
/// had a usable weight, so that weighted_round_robin fell back to
/// round_robin.
pub static WRR_RR_FALLBACK: MetricDescriptor = experimental(
    "grpc.lb.wrr.rr_fallback",
    "EXPERIMENTAL. Number of scheduler updates in which there were not enough endpoints with valid weight, which caused the WRR policy to fall back to RR behavior.",
    "{update}",
    InstrumentKind::Counter,
    &[TARGET],
    &[LOCALITY],
);

/// `grpc.lb.wrr.endpoint_weight_not_yet_usable`: endpoints, per scheduler
/// update, that have no usable weight yet (no load report yet, or still in
/// the blackout period).
pub static WRR_ENDPOINT_WEIGHT_NOT_YET_USABLE: MetricDescriptor = experimental(
    "grpc.lb.wrr.endpoint_weight_not_yet_usable",
    "EXPERIMENTAL. Number of endpoints from each scheduler update that don't yet have usable weight information (i.e., either the load report has not yet been received, or it is within the blackout period).",
    "{endpoint}",
    InstrumentKind::Counter,
    &[TARGET],
    &[LOCALITY],
);

/// `grpc.lb.wrr.endpoint_weight_stale`: endpoints, per scheduler update,
/// whose latest weight is older than the expiration period.
pub static WRR_ENDPOINT_WEIGHT_STALE: MetricDescriptor = experimental(
    "grpc.lb.wrr.endpoint_weight_stale",
    "EXPERIMENTAL. Number of endpoints from each scheduler update whose latest weight is older than the expiration period.",
    "{endpoint}",
    InstrumentKind::Counter,
    &[TARGET],
    &[LOCALITY],
);

/// `grpc.lb.wrr.endpoint_weights`: each endpoint's weight at every
/// scheduler update; 0 for an endpoint without a usable weight.
pub static WRR_ENDPOINT_WEIGHTS: MetricDescriptor = experimental(
    "grpc.lb.wrr.endpoint_weights",
    "EXPERIMENTAL. Weight of each endpoint, recorded on every scheduler update. Endpoints without usable weights will be recorded as weight 0.",
    "{weight}",
    InstrumentKind::Histogram,
    &[TARGET],
    &[LOCALITY],
);

/// `grpc.lb.pick_first.disconnections`: times the connection pick_first
/// selected was lost.
pub static PICK_FIRST_DISCONNECTIONS: MetricDescriptor = experimental(
    "grpc.lb.pick_first.disconnections",
    "EXPERIMENTAL. Number of times the selected subchannel becomes disconnected.",
    "{disconnection}",
    InstrumentKind::Counter,
    &[TARGET],
    &[],
);

/// `grpc.lb.pick_first.connection_attempts_succeeded`: connection attempts
/// of pick_first that succeeded.
pub static PICK_FIRST_CONNECTION_ATTEMPTS_SUCCEEDED: MetricDescriptor = experimental(
    "grpc.lb.pick_first.connection_attempts_succeeded",
    "EXPERIMENTAL. Number of successful connection attempts.",
    "{attempt}",
    InstrumentKind::Counter,
    &[TARGET],
    &[],
);

/// `grpc.lb.pick_first.connection_attempts_failed`: connection attempts of
/// pick_first that failed.
pub static PICK_FIRST_CONNECTION_ATTEMPTS_FAILED: MetricDescriptor = experimental(
    "grpc.lb.pick_first.connection_attempts_failed",
    "EXPERIMENTAL. Number of failed connection attempts.",
    "{attempt}",
    InstrumentKind::Counter,
    &[TARGET],
    &[],
);

/// `grpc.subchannel.disconnections`: times an open connection of a
/// subchannel ended, with why ([gRFC A94]). It replaces
/// [`PICK_FIRST_DISCONNECTIONS`], which is still recorded for now.
///
/// [gRFC A94]: https://github.com/grpc/proposal/blob/master/A94-subchannel-otel-metrics.md
pub static SUBCHANNEL_DISCONNECTIONS: MetricDescriptor = experimental(
    "grpc.subchannel.disconnections",
    "EXPERIMENTAL. Number of times the selected subchannel becomes disconnected.",
    "{disconnection}",
    InstrumentKind::Counter,
    &[TARGET],
    &[BACKEND_SERVICE, LOCALITY, DISCONNECT_ERROR],
);

/// `grpc.subchannel.connection_attempts_succeeded`: a subchannel's dials
/// that succeeded ([gRFC A94]).
///
/// [gRFC A94]: https://github.com/grpc/proposal/blob/master/A94-subchannel-otel-metrics.md
pub static SUBCHANNEL_CONNECTION_ATTEMPTS_SUCCEEDED: MetricDescriptor = experimental(
    "grpc.subchannel.connection_attempts_succeeded",
    "EXPERIMENTAL. Number of successful connection attempts.",
    "{attempt}",
    InstrumentKind::Counter,
    &[TARGET],
    &[BACKEND_SERVICE, LOCALITY],
);

/// `grpc.subchannel.connection_attempts_failed`: a subchannel's dials that
/// failed; a dial given up because the subchannel closed isn't counted
/// ([gRFC A94]).
///
/// [gRFC A94]: https://github.com/grpc/proposal/blob/master/A94-subchannel-otel-metrics.md
pub static SUBCHANNEL_CONNECTION_ATTEMPTS_FAILED: MetricDescriptor = experimental(
    "grpc.subchannel.connection_attempts_failed",
    "EXPERIMENTAL. Number of failed connection attempts.",
    "{attempt}",
    InstrumentKind::Counter,
    &[TARGET],
    &[BACKEND_SERVICE, LOCALITY],
);

/// `grpc.xds_client.connected`: 1 while the xDS client has a working ADS
/// stream to the server, 0 after the stream failed without a response.
pub static XDS_CLIENT_CONNECTED: MetricDescriptor = experimental(
    "grpc.xds_client.connected",
    "EXPERIMENTAL. Whether or not the xDS client currently has a working ADS stream to the xDS server.",
    "{bool}",
    InstrumentKind::Gauge,
    &[TARGET, XDS_SERVER],
    &[],
);

/// `grpc.xds_client.server_failure`: times an xDS server went from healthy
/// to unhealthy (gRFC A57).
pub static XDS_CLIENT_SERVER_FAILURE: MetricDescriptor = experimental(
    "grpc.xds_client.server_failure",
    "EXPERIMENTAL. A counter of xDS servers going from healthy to unhealthy. A server goes unhealthy when we have a connectivity failure or when the ADS stream fails without seeing a response message, as per gRFC A57.",
    "{failure}",
    InstrumentKind::Counter,
    &[TARGET, XDS_SERVER],
    &[],
);

/// `grpc.xds_client.resource_updates_valid`: resources received that were
/// valid, changed or not.
pub static XDS_CLIENT_RESOURCE_UPDATES_VALID: MetricDescriptor = experimental(
    "grpc.xds_client.resource_updates_valid",
    "EXPERIMENTAL. A counter of resources received that were considered valid. The counter will be incremented even for resources that have not changed.",
    "{resource}",
    InstrumentKind::Counter,
    &[TARGET, XDS_SERVER, XDS_RESOURCE_TYPE],
    &[],
);

/// `grpc.xds_client.resource_updates_invalid`: resources received that
/// were invalid.
pub static XDS_CLIENT_RESOURCE_UPDATES_INVALID: MetricDescriptor = experimental(
    "grpc.xds_client.resource_updates_invalid",
    "EXPERIMENTAL. A counter of resources received that were considered invalid.",
    "{resource}",
    InstrumentKind::Counter,
    &[TARGET, XDS_SERVER, XDS_RESOURCE_TYPE],
    &[],
);

/// `grpc.xds_client.resources`: the xDS resources the client has, by
/// authority, cache state and type.
pub static XDS_CLIENT_RESOURCES: MetricDescriptor = experimental(
    "grpc.xds_client.resources",
    "EXPERIMENTAL. Number of xDS resources.",
    "{resource}",
    InstrumentKind::Gauge,
    &[TARGET, XDS_AUTHORITY, XDS_CACHE_STATE, XDS_RESOURCE_TYPE],
    &[],
);

/// `grpc.lb.outlier_detection.ejections_enforced`: endpoints outlier
/// detection ejected, by detection method ([gRFC A91]).
///
/// [gRFC A91]: https://github.com/grpc/proposal/blob/master/A91-outlier-detection-metrics.md
pub static OUTLIER_DETECTION_EJECTIONS_ENFORCED: MetricDescriptor = experimental(
    "grpc.lb.outlier_detection.ejections_enforced",
    "EXPERIMENTAL. Enforced outlier ejections by ejection reason.",
    "{ejection}",
    InstrumentKind::Counter,
    &[TARGET, OUTLIER_DETECTION_METHOD],
    &[BACKEND_SERVICE],
);

/// `grpc.lb.outlier_detection.ejections_unenforced`: outliers outlier
/// detection found but didn't eject, by detection method and reason
/// ([gRFC A91]).
///
/// [gRFC A91]: https://github.com/grpc/proposal/blob/master/A91-outlier-detection-metrics.md
pub static OUTLIER_DETECTION_EJECTIONS_UNENFORCED: MetricDescriptor = experimental(
    "grpc.lb.outlier_detection.ejections_unenforced",
    "EXPERIMENTAL. Unenforced outlier ejections due to either max ejection percentage or enforcement_percentage.",
    "{ejection}",
    InstrumentKind::Counter,
    &[TARGET, OUTLIER_DETECTION_METHOD, OUTLIER_UNENFORCED_REASON],
    &[BACKEND_SERVICE],
);

static REGISTRY: [&MetricDescriptor; 17] = [
    &WRR_RR_FALLBACK,
    &WRR_ENDPOINT_WEIGHT_NOT_YET_USABLE,
    &WRR_ENDPOINT_WEIGHT_STALE,
    &WRR_ENDPOINT_WEIGHTS,
    &PICK_FIRST_DISCONNECTIONS,
    &PICK_FIRST_CONNECTION_ATTEMPTS_SUCCEEDED,
    &PICK_FIRST_CONNECTION_ATTEMPTS_FAILED,
    &SUBCHANNEL_DISCONNECTIONS,
    &SUBCHANNEL_CONNECTION_ATTEMPTS_SUCCEEDED,
    &SUBCHANNEL_CONNECTION_ATTEMPTS_FAILED,
    &XDS_CLIENT_CONNECTED,
    &XDS_CLIENT_SERVER_FAILURE,
    &XDS_CLIENT_RESOURCE_UPDATES_VALID,
    &XDS_CLIENT_RESOURCE_UPDATES_INVALID,
    &XDS_CLIENT_RESOURCES,
    &OUTLIER_DETECTION_EJECTIONS_ENFORCED,
    &OUTLIER_DETECTION_EJECTIONS_UNENFORCED,
];

/// Every metric grpc-compio and its crates record outside calls: what a
/// stats plugin creates instruments for. Names are unique.
pub fn registry() -> &'static [&'static MetricDescriptor] {
    &REGISTRY
}

/// Records metrics that aren't per call: a stats plugin. It is shared by
/// every core (`Send + Sync`), and should record without blocking, as
/// OpenTelemetry's instruments do.
///
/// `labels` are the values of the metric's
/// [`labels`](MetricDescriptor::labels) and `optional_labels` of its
/// [`optional_labels`](MetricDescriptor::optional_labels), in order. A
/// plugin ignores metrics it doesn't know or has disabled.
pub trait MetricsRecorder: Send + Sync {
    /// Adds `value` to a [counter](InstrumentKind::Counter).
    fn add_counter(
        &self,
        metric: &MetricDescriptor,
        value: u64,
        labels: &[&str],
        optional_labels: &[&str],
    );

    /// Records `value` in a [histogram](InstrumentKind::Histogram).
    fn record_histogram(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional_labels: &[&str],
    );

    /// Sets a [gauge](InstrumentKind::Gauge) to `value`.
    fn record_gauge(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    );
}

/// A [`MetricsRecorder`] and the `grpc.target` of what records through it
/// (a channel's policies, an xDS client), which it puts first in every
/// recording. Without a recorder it records nothing. Cheap to clone; it
/// stays on its core.
#[derive(Clone, Default)]
pub struct MetricsScope {
    recorder: Option<Arc<dyn MetricsRecorder>>,
    target: Rc<str>,
}

impl MetricsScope {
    /// Records into `recorder`, with `grpc.target` set to `target`.
    pub fn new(recorder: Arc<dyn MetricsRecorder>, target: &str) -> Self {
        MetricsScope {
            recorder: Some(recorder),
            target: Rc::from(target),
        }
    }

    /// Records nothing.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Whether there is a recorder.
    pub fn is_enabled(&self) -> bool {
        self.recorder.is_some()
    }

    /// The `grpc.target` it records.
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Adds `value` to counter `metric`, whose labels after `grpc.target`
    /// are `labels`.
    pub fn add_counter(
        &self,
        metric: &MetricDescriptor,
        value: u64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some(recorder) = &self.recorder {
            let labels = self.with_target(labels);
            recorder.add_counter(metric, value, &labels, optional_labels);
        }
    }

    /// Records `value` in histogram `metric`, whose labels after
    /// `grpc.target` are `labels`.
    pub fn record_histogram(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some(recorder) = &self.recorder {
            let labels = self.with_target(labels);
            recorder.record_histogram(metric, value, &labels, optional_labels);
        }
    }

    /// Sets gauge `metric`, whose labels after `grpc.target` are `labels`,
    /// to `value`.
    pub fn record_gauge(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if let Some(recorder) = &self.recorder {
            let labels = self.with_target(labels);
            recorder.record_gauge(metric, value, &labels, optional_labels);
        }
    }

    fn with_target<'a>(&'a self, labels: &[&'a str]) -> Vec<&'a str> {
        let mut all = Vec::with_capacity(labels.len() + 1);
        all.push(&*self.target);
        all.extend_from_slice(labels);
        all
    }
}

impl fmt::Debug for MetricsScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsScope")
            .field("enabled", &self.is_enabled())
            .field("target", &self.target)
            .finish()
    }
}

/// A recorder that keeps what it is given, for tests: each recording as
/// (name, value, labels, optional labels).
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct TestRecorder {
    // Tests only; a lock is fine here.
    #[allow(clippy::disallowed_types)]
    records: std::sync::Mutex<Vec<TestRecord>>,
}

/// One recording a [`TestRecorder`] kept.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct TestRecord {
    pub name: &'static str,
    pub value: f64,
    pub labels: Vec<String>,
    pub optional_labels: Vec<String>,
}

impl TestRecorder {
    /// What it kept, and forgets it.
    pub fn take(&self) -> Vec<TestRecord> {
        std::mem::take(&mut *self.records.lock().expect("not poisoned"))
    }

    /// The sum of the values recorded for `name` (the last value, for a
    /// gauge, per label set: see [`gauges`](Self::gauges)), without taking.
    pub fn sum(&self, name: &str) -> f64 {
        self.records
            .lock()
            .expect("not poisoned")
            .iter()
            .filter(|r| r.name == name)
            .map(|r| r.value)
            .sum()
    }

    /// What was recorded for `name`, without taking.
    pub fn of(&self, name: &str) -> Vec<TestRecord> {
        self.records
            .lock()
            .expect("not poisoned")
            .iter()
            .filter(|r| r.name == name)
            .cloned()
            .collect()
    }

    fn keep(&self, metric: &MetricDescriptor, value: f64, labels: &[&str], optional: &[&str]) {
        let name = metric.name;
        self.records.lock().expect("not poisoned").push(TestRecord {
            name,
            value,
            labels: labels.iter().map(|l| (*l).to_owned()).collect(),
            optional_labels: optional.iter().map(|l| (*l).to_owned()).collect(),
        });
    }
}

impl MetricsRecorder for TestRecorder {
    fn add_counter(
        &self,
        metric: &MetricDescriptor,
        value: u64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value as f64, labels, optional);
    }

    fn record_histogram(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value, labels, optional);
    }

    fn record_gauge(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value as f64, labels, optional);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_unique_and_experimental_metrics_are_off() {
        let mut names: Vec<&str> = registry().iter().map(|d| d.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), registry().len(), "duplicate metric names");
        for d in registry() {
            assert!(!d.enabled_by_default, "{} is experimental", d.name);
            assert_eq!(d.labels[0], TARGET, "{} starts with the target", d.name);
            assert!(d.description.starts_with("EXPERIMENTAL."));
        }
    }

    #[test]
    fn a_scope_puts_the_target_first() {
        let recorder = Arc::new(TestRecorder::default());
        let scope = MetricsScope::new(recorder.clone(), "dns:///a:1");
        scope.add_counter(&XDS_CLIENT_SERVER_FAILURE, 2, &["xds:///s"], &[]);
        scope.record_histogram(
            &WRR_ENDPOINT_WEIGHTS,
            1.5,
            &[],
            &["{region=r, zone=z, sub_zone=s}"],
        );
        scope.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["xds:///s"], &[]);
        let records = recorder.take();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].name, "grpc.xds_client.server_failure");
        assert_eq!(records[0].labels, ["dns:///a:1", "xds:///s"]);
        assert_eq!(records[0].value, 2.0);
        assert_eq!(records[1].labels, ["dns:///a:1"]);
        assert_eq!(
            records[1].optional_labels,
            ["{region=r, zone=z, sub_zone=s}"]
        );
        assert_eq!(records[2].value, 1.0);
        // Nothing without a recorder.
        let off = MetricsScope::disabled();
        assert!(!off.is_enabled());
        off.add_counter(&WRR_RR_FALLBACK, 1, &[], &[""]);
    }
}
