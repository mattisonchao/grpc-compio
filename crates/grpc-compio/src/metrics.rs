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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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
/// The optional label telling how well a connection is protected
/// (`grpc.security_level`, gRFC A94): `none`, `integrity_only` or
/// `privacy_and_integrity`.
pub const SECURITY_LEVEL: &str = "grpc.security_level";
/// The label naming how a TLS handshake ended
/// (`grpc.tls.handshake.result`, gRFC A118): `SUCCESS`, or why it failed,
/// as `CERTIFICATE_EXPIRED` or `HANDSHAKE_TIMEOUT` (`UNKNOWN_FAILURE` when
/// it can't tell).
pub const TLS_HANDSHAKE_RESULT: &str = "grpc.tls.handshake.result";
/// The optional label telling whether a TLS handshake resumed a session
/// (`grpc.tls.handshake.resumed`, gRFC A118): `FULL_HANDSHAKE` or
/// `RESUMED_HANDSHAKE`.
pub const TLS_HANDSHAKE_RESUMED: &str = "grpc.tls.handshake.resumed";
/// The optional label of a TCP metric naming the connection's local IP
/// address (`network.local.address`, gRFC A80).
pub const NETWORK_LOCAL_ADDRESS: &str = "network.local.address";
/// The optional label naming the connection's local port
/// (`network.local.port`, gRFC A80).
pub const NETWORK_LOCAL_PORT: &str = "network.local.port";
/// The optional label naming the peer's IP address (`network.peer.address`,
/// gRFC A80).
pub const NETWORK_PEER_ADDRESS: &str = "network.peer.address";
/// The optional label naming the peer's port (`network.peer.port`, gRFC
/// A80).
pub const NETWORK_PEER_PORT: &str = "network.peer.port";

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
    /// A counter of `i64`s that goes up and down, such as open connections.
    UpDownCounter,
    /// A gauge of `i64`s whose values a [`MetricsCallback`] reports when the
    /// plugin collects ([gRFC A79]), not recorded as they change.
    ///
    /// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
    CallbackGauge,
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

impl MetricDescriptor {
    /// A metric of `kind` named `name`, off by default (see
    /// [`enabled_by_default`](Self::enabled_by_default)): for a component
    /// outside grpc-compio to [register](register_metric).
    pub const fn new(
        name: &'static str,
        description: &'static str,
        unit: &'static str,
        kind: InstrumentKind,
        labels: &'static [&'static str],
        optional_labels: &'static [&'static str],
    ) -> Self {
        experimental(name, description, unit, kind, labels, optional_labels)
    }

    /// This metric, on by default when `on`.
    pub const fn enabled_by_default(mut self, on: bool) -> Self {
        self.enabled_by_default = on;
        self
    }
}

/// Names a [`MetricsCallback`] registered with a recorder. Unique in the
/// process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CallbackId(u64);

/// A callback that reports the current values of some
/// [callback gauges](InstrumentKind::CallbackGauge) when a plugin collects
/// them ([gRFC A79]). Made with [`MetricsScope::register_callback`].
///
/// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
pub struct MetricsCallback {
    metrics: Vec<&'static MetricDescriptor>,
    f: Box<CallbackFn>,
}

mod callback;
mod descriptors;
mod scope;
mod testing;

pub use callback::*;
pub use descriptors::*;
pub use scope::*;
pub use testing::*;

static REGISTRY: [&MetricDescriptor; 34] = [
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
    &SUBCHANNEL_OPEN_CONNECTIONS,
    &XDS_CLIENT_CONNECTED,
    &XDS_CLIENT_SERVER_FAILURE,
    &XDS_CLIENT_RESOURCE_UPDATES_VALID,
    &XDS_CLIENT_RESOURCE_UPDATES_INVALID,
    &XDS_CLIENT_RESOURCES,
    &OUTLIER_DETECTION_EJECTIONS_ENFORCED,
    &OUTLIER_DETECTION_EJECTIONS_UNENFORCED,
    &CLIENT_TLS_HANDSHAKES,
    &SERVER_TLS_HANDSHAKES,
    &TCP_MIN_RTT,
    &TCP_DELIVERY_RATE,
    &TCP_PACKETS_SENT,
    &TCP_PACKETS_RETRANSMITTED,
    &TCP_PACKETS_SPURIOUS_RETRANSMITTED,
    &TCP_RECURRING_RETRANSMITS,
    &TCP_BYTES_SENT,
    &TCP_BYTES_RETRANSMITTED,
    &TCP_CONNECTIONS_CREATED,
    &TCP_CONNECTION_COUNT,
    &TCP_SYSCALL_WRITES,
    &TCP_WRITE_SIZE,
    &TCP_SYSCALL_READS,
    &TCP_READ_SIZE,
];

/// Descriptors other crates registered ([`register_metric`]).
// Written at startup and read when a plugin or channel is made, never per
// call: a lock is fine.
#[allow(clippy::disallowed_types)]
static REGISTERED: Mutex<Vec<&'static MetricDescriptor>> = Mutex::new(Vec::new());

/// Recorders every channel and server records into ([`register_recorder`]).
#[allow(clippy::disallowed_types)]
static GLOBAL_RECORDERS: Mutex<Vec<Arc<dyn MetricsRecorder>>> = Mutex::new(Vec::new());

/// Every metric grpc-compio, its crates and other registered components
/// ([`register_metric`]) record outside calls: what a stats plugin creates
/// instruments for when it is built. Names are unique.
pub fn registry() -> Vec<&'static MetricDescriptor> {
    let registered = REGISTERED.lock().unwrap_or_else(|e| e.into_inner());
    REGISTRY
        .iter()
        .copied()
        .chain(registered.iter().copied())
        .collect()
}

/// Registers the metric `descriptor` of a component outside grpc-compio,
/// such as a custom load-balancing policy, in the [`registry`]: stats
/// plugins built afterwards create its instrument ([gRFC A79]'s global
/// instruments registry). Register at startup, before building plugins.
///
/// ```
/// use grpc_compio::metrics::{self, InstrumentKind, MetricDescriptor, TARGET};
///
/// static PICKS: MetricDescriptor = MetricDescriptor::new(
///     "example.lb.picks",
///     "EXPERIMENTAL. Picks made by the example policy.",
///     "{pick}",
///     InstrumentKind::Counter,
///     &[TARGET],
///     &[],
/// );
/// metrics::register_metric(&PICKS).unwrap();
/// assert!(metrics::registry().iter().any(|d| d.name == "example.lb.picks"));
/// // A name can be registered once.
/// assert!(metrics::register_metric(&PICKS).is_err());
/// ```
///
/// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
pub fn register_metric(descriptor: &'static MetricDescriptor) -> Result<(), MetricsError> {
    let mut registered = REGISTERED.lock().unwrap_or_else(|e| e.into_inner());
    let taken = REGISTRY
        .iter()
        .chain(registered.iter())
        .any(|d| d.name == descriptor.name);
    if taken {
        return Err(MetricsError::DuplicateName(descriptor.name.to_owned()));
    }
    registered.push(descriptor);
    Ok(())
}

/// Registers `recorder` with every channel and server made afterwards
/// ([gRFC A79]'s stats plugin registry), besides the recorder an endpoint
/// or server builder names: a channel records into it when
/// [`is_enabled_for_channel`](MetricsRecorder::is_enabled_for_channel)
/// says so, a server when
/// [`is_enabled_for_server`](MetricsRecorder::is_enabled_for_server) does.
///
/// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
pub fn register_recorder(recorder: Arc<dyn MetricsRecorder>) {
    GLOBAL_RECORDERS
        .lock()
        .unwrap_or_else(|e| e.into_inner()) // coverage: unreachable (nothing panics while holding this lock)
        .push(recorder);
}

/// The registered recorders that `accepts`.
#[cfg(any(feature = "client", feature = "server"))]
fn global_recorders(
    accepts: impl Fn(&dyn MetricsRecorder) -> bool,
) -> Vec<Arc<dyn MetricsRecorder>> {
    GLOBAL_RECORDERS
        .lock()
        .unwrap_or_else(|e| e.into_inner()) // coverage: unreachable (nothing panics while holding this lock)
        .iter()
        .filter(|r| accepts(&***r))
        .cloned()
        .collect()
}

/// A mistake registering metrics.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MetricsError {
    /// A metric of this name is in the [`registry`] already.
    #[error("a metric named {0} is registered already")]
    DuplicateName(String),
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

    /// Adds `value` (negative to subtract) to an
    /// [up/down counter](InstrumentKind::UpDownCounter). Does nothing by
    /// default.
    fn add_up_down_counter(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        let _ = (metric, value, labels, optional_labels);
    }

    /// Keeps `callback` under `id` until
    /// [`unregister_callback`](Self::unregister_callback), and runs it each
    /// time the plugin collects its [callback gauges](InstrumentKind::CallbackGauge)
    /// ([gRFC A79]): it reports their current values. It runs on the
    /// plugin's collection thread. Does nothing by default.
    ///
    /// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
    fn register_callback(&self, id: CallbackId, callback: Arc<MetricsCallback>) {
        let _ = (id, callback);
    }

    /// Forgets the callback registered under `id`.
    fn unregister_callback(&self, id: CallbackId) {
        let _ = id;
    }

    /// Whether a channel to `target` (its `grpc.target`) for `authority`
    /// records into this recorder when it was
    /// [registered globally](register_recorder). Yes by default.
    fn is_enabled_for_channel(&self, target: &str, authority: &str) -> bool {
        let _ = (target, authority);
        true
    }

    /// Whether servers record into this recorder when it was
    /// [registered globally](register_recorder). Yes by default.
    fn is_enabled_for_server(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;
