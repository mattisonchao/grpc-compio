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
    &[LOCALITY, BACKEND_SERVICE],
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
    &[LOCALITY, BACKEND_SERVICE],
);

/// `grpc.lb.wrr.endpoint_weight_stale`: endpoints, per scheduler update,
/// whose latest weight is older than the expiration period.
pub static WRR_ENDPOINT_WEIGHT_STALE: MetricDescriptor = experimental(
    "grpc.lb.wrr.endpoint_weight_stale",
    "EXPERIMENTAL. Number of endpoints from each scheduler update whose latest weight is older than the expiration period.",
    "{endpoint}",
    InstrumentKind::Counter,
    &[TARGET],
    &[LOCALITY, BACKEND_SERVICE],
);

/// `grpc.lb.wrr.endpoint_weights`: each endpoint's weight at every
/// scheduler update; 0 for an endpoint without a usable weight.
pub static WRR_ENDPOINT_WEIGHTS: MetricDescriptor = experimental(
    "grpc.lb.wrr.endpoint_weights",
    "EXPERIMENTAL. Weight of each endpoint, recorded on every scheduler update. Endpoints without usable weights will be recorded as weight 0.",
    "{weight}",
    InstrumentKind::Histogram,
    &[TARGET],
    &[LOCALITY, BACKEND_SERVICE],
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

/// `grpc.subchannel.open_connections`: a subchannel's open connections
/// ([gRFC A94]).
///
/// [gRFC A94]: https://github.com/grpc/proposal/blob/master/A94-subchannel-otel-metrics.md
pub static SUBCHANNEL_OPEN_CONNECTIONS: MetricDescriptor = experimental(
    "grpc.subchannel.open_connections",
    "EXPERIMENTAL. Number of open connections.",
    "{connection}",
    InstrumentKind::UpDownCounter,
    &[TARGET],
    &[SECURITY_LEVEL, BACKEND_SERVICE, LOCALITY],
);

/// `grpc.xds_client.connected`: 1 while the xDS client has a working ADS
/// stream to the server, 0 after the stream failed without a response.
pub static XDS_CLIENT_CONNECTED: MetricDescriptor = experimental(
    "grpc.xds_client.connected",
    "EXPERIMENTAL. Whether or not the xDS client currently has a working ADS stream to the xDS server.",
    "{bool}",
    InstrumentKind::CallbackGauge,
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
    InstrumentKind::CallbackGauge,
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

/// `grpc.client.tls.handshakes`: TLS handshakes a channel's connections
/// made, by result ([gRFC A118]).
///
/// [gRFC A118]: https://github.com/grpc/proposal/blob/master/A118-tls-telemetry.md
pub static CLIENT_TLS_HANDSHAKES: MetricDescriptor = experimental(
    "grpc.client.tls.handshakes",
    "EXPERIMENTAL: The number of handshakes performed on the client side. The primary useful information comes from the the labels, in particular the result label contains information on why a handshake failed if it did not succeed.",
    "{handshake}",
    InstrumentKind::Counter,
    &[TARGET, TLS_HANDSHAKE_RESULT],
    &[TLS_HANDSHAKE_RESUMED, LOCALITY, BACKEND_SERVICE],
);

/// `grpc.server.tls.handshakes`: TLS handshakes a server's connections
/// made, by result ([gRFC A118]). It has no `grpc.target`.
///
/// [gRFC A118]: https://github.com/grpc/proposal/blob/master/A118-tls-telemetry.md
pub static SERVER_TLS_HANDSHAKES: MetricDescriptor = experimental(
    "grpc.server.tls.handshakes",
    "EXPERIMENTAL: The number of handshakes performed on the server side. The primary useful information comes from the the labels, in particular the result label contains information on why a handshake failed if it did not succeed.",
    "{handshake}",
    InstrumentKind::Counter,
    &[TLS_HANDSHAKE_RESULT],
    &[TLS_HANDSHAKE_RESUMED],
);

/// A gRFC A80 TCP metric: experimental, no required labels, and the
/// optional network address labels.
const fn tcp(
    name: &'static str,
    description: &'static str,
    unit: &'static str,
    kind: InstrumentKind,
) -> MetricDescriptor {
    experimental(name, description, unit, kind, &[], &NETWORK_LABELS)
}

/// The optional labels of every gRFC A80 TCP metric.
const NETWORK_LABELS: [&str; 4] = [
    NETWORK_LOCAL_ADDRESS,
    NETWORK_LOCAL_PORT,
    NETWORK_PEER_ADDRESS,
    NETWORK_PEER_PORT,
];

/// `grpc.tcp.min_rtt`: the kernel's estimate of the connection's minimum
/// round trip time, in seconds ([gRFC A80]; Linux `TCP_INFO`).
///
/// [gRFC A80]: https://github.com/grpc/proposal/blob/master/A80-tcp-telemetry.md
pub static TCP_MIN_RTT: MetricDescriptor = tcp(
    "grpc.tcp.min_rtt",
    "EXPERIMENTAL. TCP's current estimate of minimum round trip time (RTT). It can be used as an indication of the network health between two endpoints.",
    "s",
    InstrumentKind::Histogram,
);
/// `grpc.tcp.delivery_rate`: the connection's most recent throughput while
/// the application didn't limit it, in bytes per second (gRFC A80).
pub static TCP_DELIVERY_RATE: MetricDescriptor = tcp(
    "grpc.tcp.delivery_rate",
    "EXPERIMENTAL. TCP's most recent measure of the connection's \"non-app-limited\" throughput. The term non-app-limited means that the link is saturated by the application. The delivery rate is only reported when it is non-app-limited.",
    "By/s",
    InstrumentKind::Histogram,
);
/// `grpc.tcp.packets_sent`: packets TCP sent, retransmissions included
/// (gRFC A80).
pub static TCP_PACKETS_SENT: MetricDescriptor = tcp(
    "grpc.tcp.packets_sent",
    "EXPERIMENTAL. Total packets sent by TCP including retransmissions and spurious retransmissions.",
    "{packet}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.packets_retransmitted`: packets TCP sent again (gRFC A80).
pub static TCP_PACKETS_RETRANSMITTED: MetricDescriptor = tcp(
    "grpc.tcp.packets_retransmitted",
    "EXPERIMENTAL. Total packets sent by TCP except those sent for the first time. A packet may be retransmitted multiple times and will be counted multiple times as retransmitted. Retransmission counts include spurious retransmissions.",
    "{packet}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.packets_spurious_retransmitted`: retransmissions later found
/// unneeded (gRFC A80).
pub static TCP_PACKETS_SPURIOUS_RETRANSMITTED: MetricDescriptor = tcp(
    "grpc.tcp.packets_spurious_retransmitted",
    "EXPERIMENTAL. Total packets retransmitted by TCP that were later found to be unnecessary. These packets are acknowledged for the second time or more. Multiple spurious retransmissions for the same packet are counted multiple times.",
    "{packet}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.recurring_retransmits`: times the latest segment was
/// retransmitted on a timeout and still unacknowledged when the connection
/// closed (gRFC A80).
pub static TCP_RECURRING_RETRANSMITS: MetricDescriptor = tcp(
    "grpc.tcp.recurring_retransmits",
    "EXPERIMENTAL. The number of times the latest TCP packet (TCP sequence) was retransmitted due to expiration of TCP retransmission timer (RTO), and not acknowledged at the time the connection was closed.",
    "{packet}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.bytes_sent`: bytes TCP sent, retransmissions included (gRFC
/// A80).
pub static TCP_BYTES_SENT: MetricDescriptor = tcp(
    "grpc.tcp.bytes_sent",
    "EXPERIMENTAL. Total bytes sent by TCP including retransmissions and spurious retransmissions.",
    "By",
    InstrumentKind::Counter,
);
/// `grpc.tcp.bytes_retransmitted`: bytes TCP sent again (gRFC A80).
pub static TCP_BYTES_RETRANSMITTED: MetricDescriptor = tcp(
    "grpc.tcp.bytes_retransmitted",
    "EXPERIMENTAL. Total bytes sent by TCP except those sent for the first time. A byte sequence may be retransmitted multiple times and will be counted multiple times as retransmitted. Retransmission counts include spurious retransmissions.",
    "By",
    InstrumentKind::Counter,
);
/// `grpc.tcp.connections_created`: TCP connections made (gRFC A80).
pub static TCP_CONNECTIONS_CREATED: MetricDescriptor = tcp(
    "grpc.tcp.connections_created",
    "EXPERIMENTAL. Number of TCP connections created.",
    "{connection}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.connection_count`: TCP connections open (gRFC A80).
pub static TCP_CONNECTION_COUNT: MetricDescriptor = tcp(
    "grpc.tcp.connection_count",
    "EXPERIMENTAL. Number of active TCP connections.",
    "{connection}",
    InstrumentKind::UpDownCounter,
);
/// `grpc.tcp.syscall_writes`: writes to TCP sockets (gRFC A80).
pub static TCP_SYSCALL_WRITES: MetricDescriptor = tcp(
    "grpc.tcp.syscall_writes",
    "EXPERIMENTAL. The number of times we invoked the sendmsg (or sendmmsg) syscall and wrote data to the TCP socket.",
    "{syscall}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.write_size`: the bytes of each write (gRFC A80).
pub static TCP_WRITE_SIZE: MetricDescriptor = tcp(
    "grpc.tcp.write_size",
    "EXPERIMENTAL. The number of bytes offered to each syscall_write.",
    "By",
    InstrumentKind::Histogram,
);
/// `grpc.tcp.syscall_reads`: reads from TCP sockets (gRFC A80).
pub static TCP_SYSCALL_READS: MetricDescriptor = tcp(
    "grpc.tcp.syscall_reads",
    "EXPERIMENTAL. The number of times we invoked the recvmsg (or recvmmsg or zero copy getsockopt) syscall and read data from the TCP socket.",
    "{syscall}",
    InstrumentKind::Counter,
);
/// `grpc.tcp.read_size`: the bytes of each read (gRFC A80).
pub static TCP_READ_SIZE: MetricDescriptor = tcp(
    "grpc.tcp.read_size",
    "EXPERIMENTAL. The number of bytes received by each syscall_read.",
    "By",
    InstrumentKind::Histogram,
);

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
        .unwrap_or_else(|e| e.into_inner())
        .push(recorder);
}

/// The registered recorders that `accepts`.
#[cfg(any(feature = "client", feature = "server"))]
fn global_recorders(
    accepts: impl Fn(&dyn MetricsRecorder) -> bool,
) -> Vec<Arc<dyn MetricsRecorder>> {
    GLOBAL_RECORDERS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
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

/// Names a [`MetricsCallback`] registered with a recorder. Unique in the
/// process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CallbackId(u64);

impl CallbackId {
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        CallbackId(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// Where a [`MetricsCallback`] reports the values of its callback gauges.
pub trait CallbackReporter {
    /// Reports that callback gauge `metric` is `value` for these labels,
    /// given as in [`MetricsRecorder::record_gauge`].
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    );
}

type CallbackFn = dyn Fn(&mut dyn CallbackReporter) + Send + Sync;

/// A callback that reports the current values of some
/// [callback gauges](InstrumentKind::CallbackGauge) when a plugin collects
/// them ([gRFC A79]). Made with [`MetricsScope::register_callback`].
///
/// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
pub struct MetricsCallback {
    metrics: Vec<&'static MetricDescriptor>,
    f: Box<CallbackFn>,
}

impl MetricsCallback {
    /// The callback gauges it reports.
    pub fn metrics(&self) -> &[&'static MetricDescriptor] {
        &self.metrics
    }

    /// Runs it: it reports each of its gauges' values to `reporter`.
    pub fn run(&self, reporter: &mut dyn CallbackReporter) {
        (self.f)(reporter)
    }
}

impl fmt::Debug for MetricsCallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.metrics.iter().map(|d| d.name).collect();
        f.debug_struct("MetricsCallback")
            .field("metrics", &names)
            .finish()
    }
}

/// A callback registered with [`MetricsScope::register_callback`]: dropping
/// it unregisters the callback from every recorder.
#[must_use = "dropping it unregisters the callback"]
pub struct CallbackRegistration {
    id: CallbackId,
    recorders: Rc<[Arc<dyn MetricsRecorder>]>,
}

impl Drop for CallbackRegistration {
    fn drop(&mut self) {
        for recorder in self.recorders.iter() {
            recorder.unregister_callback(self.id);
        }
    }
}

impl fmt::Debug for CallbackRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallbackRegistration")
            .field("id", &self.id)
            .finish()
    }
}

/// Puts the scope's target first in each report.
struct Targeted<'a> {
    target: &'a str,
    inner: &'a mut dyn CallbackReporter,
}

impl CallbackReporter for Targeted<'_> {
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        let mut all = Vec::with_capacity(labels.len() + 1);
        all.push(self.target);
        all.extend_from_slice(labels);
        self.inner.report(metric, value, &all, optional_labels);
    }
}

/// The recorders (a stats plugin's, and those [registered
/// globally](register_recorder)) and the `grpc.target` of what records
/// through them (a channel's policies and subchannels, an xDS client),
/// which it puts first in every recording. Without a recorder it records
/// nothing. Cheap to clone; it stays on its core.
#[derive(Clone)]
pub struct MetricsScope {
    recorders: Rc<[Arc<dyn MetricsRecorder>]>,
    target: Rc<str>,
    /// Whether recordings start with `target`: not a server's.
    targeted: bool,
}

impl Default for MetricsScope {
    fn default() -> Self {
        MetricsScope {
            recorders: Rc::new([]),
            target: Rc::from(""),
            targeted: true,
        }
    }
}

impl MetricsScope {
    /// Records into `recorder`, with `grpc.target` set to `target`.
    pub fn new(recorder: Arc<dyn MetricsRecorder>, target: &str) -> Self {
        MetricsScope {
            recorders: Rc::new([recorder]),
            target: Rc::from(target),
            targeted: true,
        }
    }

    /// A channel's scope: its endpoint's recorder, if any, and the global
    /// ones enabled for `target` and `authority`.
    #[cfg(feature = "client")]
    pub(crate) fn for_channel(
        own: Option<Arc<dyn MetricsRecorder>>,
        target: &str,
        authority: &str,
    ) -> Self {
        let mut recorders = global_recorders(|r| r.is_enabled_for_channel(target, authority));
        recorders.extend(own);
        MetricsScope {
            recorders: recorders.into(),
            target: Rc::from(target),
            targeted: true,
        }
    }

    /// A server's scope: its own recorder, if any, and the global ones
    /// enabled for servers. Its recordings have no `grpc.target`.
    #[cfg(feature = "server")]
    pub(crate) fn for_server(own: Option<Arc<dyn MetricsRecorder>>) -> Self {
        let mut recorders = global_recorders(|r| r.is_enabled_for_server());
        recorders.extend(own);
        MetricsScope {
            recorders: recorders.into(),
            target: Rc::from(""),
            targeted: false,
        }
    }

    /// The same recorders, without `grpc.target`: for metrics that have
    /// none, as gRFC A80's.
    #[cfg(feature = "client")]
    pub(crate) fn untargeted(&self) -> Self {
        MetricsScope {
            targeted: false,
            ..self.clone()
        }
    }

    /// Records nothing.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Whether there is a recorder.
    pub fn is_enabled(&self) -> bool {
        !self.recorders.is_empty()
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
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.add_counter(metric, value, &labels, optional_labels);
            }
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
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.record_histogram(metric, value, &labels, optional_labels);
            }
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
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.record_gauge(metric, value, &labels, optional_labels);
            }
        }
    }

    /// Adds `value` to up/down counter `metric`, whose labels after
    /// `grpc.target` are `labels`.
    pub fn add_up_down_counter(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.add_up_down_counter(metric, value, &labels, optional_labels);
            }
        }
    }

    /// Registers `f` with every recorder, as the callback of the callback
    /// gauges `metrics` ([gRFC A79]): each time a plugin collects them, `f`
    /// reports their values, with the labels after `grpc.target`. Dropping
    /// the registration unregisters it. `f` runs on the plugin's thread, so
    /// it reads shared state (atomics, a snapshot), not a core's.
    ///
    /// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
    pub fn register_callback(
        &self,
        metrics: &[&'static MetricDescriptor],
        f: impl Fn(&mut dyn CallbackReporter) + Send + Sync + 'static,
    ) -> CallbackRegistration {
        let id = CallbackId::next();
        if self.is_enabled() {
            let target: Option<Arc<str>> = self.targeted.then(|| Arc::from(&*self.target));
            let callback = Arc::new(MetricsCallback {
                metrics: metrics.to_vec(),
                f: Box::new(move |inner: &mut dyn CallbackReporter| match &target {
                    Some(target) => f(&mut Targeted { target, inner }),
                    None => f(inner),
                }),
            });
            for recorder in self.recorders.iter() {
                recorder.register_callback(id, callback.clone());
            }
        }
        CallbackRegistration {
            id,
            recorders: self.recorders.clone(),
        }
    }

    fn with_target<'a>(&'a self, labels: &[&'a str]) -> Vec<&'a str> {
        let mut all = Vec::with_capacity(labels.len() + 1);
        if self.targeted {
            all.push(&*self.target);
        }
        all.extend_from_slice(labels);
        all
    }
}

impl fmt::Debug for MetricsScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsScope")
            .field("recorders", &self.recorders.len())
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
    #[allow(clippy::disallowed_types)]
    callbacks: std::sync::Mutex<Vec<(CallbackId, Arc<MetricsCallback>)>>,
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

    fn add_up_down_counter(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value as f64, labels, optional);
    }

    fn register_callback(&self, id: CallbackId, callback: Arc<MetricsCallback>) {
        self.callbacks
            .lock()
            .expect("not poisoned")
            .push((id, callback));
    }

    fn unregister_callback(&self, id: CallbackId) {
        self.callbacks
            .lock()
            .expect("not poisoned")
            .retain(|(i, _)| *i != id);
    }
}

impl TestRecorder {
    /// Runs the registered callbacks, as a plugin collecting does: what
    /// they report is kept as recordings.
    pub fn collect(&self) {
        let callbacks: Vec<Arc<MetricsCallback>> = self
            .callbacks
            .lock()
            .expect("not poisoned")
            .iter()
            .map(|(_, c)| c.clone())
            .collect();
        let mut reporter = Collector(self);
        for callback in callbacks {
            callback.run(&mut reporter);
        }
    }

    /// How many callbacks are registered.
    pub fn callbacks(&self) -> usize {
        self.callbacks.lock().expect("not poisoned").len()
    }
}

struct Collector<'a>(&'a TestRecorder);

impl CallbackReporter for Collector<'_> {
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.0.keep(metric, value as f64, labels, optional);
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
            // Server and TCP metrics have no target.
            if !d.name.starts_with("grpc.server.") && !d.name.starts_with("grpc.tcp.") {
                assert_eq!(d.labels[0], TARGET, "{} starts with the target", d.name);
            }
            assert!(d.description.starts_with("EXPERIMENTAL"));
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

    static GAUGE: MetricDescriptor = MetricDescriptor::new(
        "test.gauge",
        "EXPERIMENTAL. A test gauge.",
        "{thing}",
        InstrumentKind::CallbackGauge,
        &[TARGET, "test.kind"],
        &["test.extra"],
    );

    #[test]
    fn up_down_counters_and_callbacks_go_through_the_scope() {
        let recorder = Arc::new(TestRecorder::default());
        let scope = MetricsScope::new(recorder.clone(), "dns:///a:1");
        scope.add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, -1, &[], &["none", "", ""]);
        let [r] = &recorder.take()[..] else { panic!() };
        assert_eq!(
            (r.name, r.value),
            ("grpc.subchannel.open_connections", -1.0)
        );
        assert_eq!(r.labels, ["dns:///a:1"]);

        let registration = scope.register_callback(&[&GAUGE], |reporter| {
            reporter.report(&GAUGE, 7, &["k"], &["x"]);
        });
        assert_eq!(recorder.callbacks(), 1);
        recorder.collect();
        recorder.collect();
        let records = recorder.take();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].name, "test.gauge");
        assert_eq!(records[0].value, 7.0);
        assert_eq!(records[0].labels, ["dns:///a:1", "k"]);
        assert_eq!(records[0].optional_labels, ["x"]);
        assert!(format!("{registration:?}").contains("CallbackRegistration"));
        drop(registration);
        assert_eq!(recorder.callbacks(), 0);
        recorder.collect();
        assert!(recorder.take().is_empty());

        // Without a recorder: nothing to register with.
        let off = MetricsScope::disabled();
        off.add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, 1, &[], &[]);
        drop(off.register_callback(&[&GAUGE], |_| unreachable!()));
    }

    #[test]
    fn a_callback_knows_its_gauges() {
        let recorder = Arc::new(TestRecorder::default());
        let scope = MetricsScope::new(recorder.clone(), "t");
        let _registration = scope.register_callback(&[&GAUGE], |_| {});
        let callback = recorder.callbacks.lock().unwrap()[0].1.clone();
        assert_eq!(callback.metrics().len(), 1);
        assert_eq!(callback.metrics()[0].name, "test.gauge");
        assert!(format!("{callback:?}").contains("test.gauge"));
    }

    #[cfg(feature = "client")]
    struct Picky(TestRecorder);

    #[cfg(feature = "client")]
    impl MetricsRecorder for Picky {
        fn add_counter(&self, m: &MetricDescriptor, v: u64, l: &[&str], o: &[&str]) {
            self.0.add_counter(m, v, l, o);
        }
        fn record_histogram(&self, m: &MetricDescriptor, v: f64, l: &[&str], o: &[&str]) {
            self.0.record_histogram(m, v, l, o);
        }
        fn record_gauge(&self, m: &MetricDescriptor, v: i64, l: &[&str], o: &[&str]) {
            self.0.record_gauge(m, v, l, o);
        }
        fn is_enabled_for_channel(&self, target: &str, authority: &str) -> bool {
            target == "dns:///picky:1" && authority == "picky:1"
        }
    }

    #[cfg(feature = "client")]
    #[test]
    fn global_recorders_join_the_channels_they_accept() {
        let picky = Arc::new(Picky(TestRecorder::default()));
        register_recorder(picky.clone());
        // Default trait methods: no up/down counters or callbacks, every
        // server.
        assert!(picky.is_enabled_for_server());
        picky.add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, 1, &[], &[]);
        picky.register_callback(
            CallbackId::next(),
            Arc::new(MetricsCallback {
                metrics: Vec::new(),
                f: Box::new(|_| {}),
            }),
        );
        picky.unregister_callback(CallbackId::next());

        let own = Arc::new(TestRecorder::default());
        let scope = MetricsScope::for_channel(Some(own.clone()), "dns:///picky:1", "picky:1");
        assert!(format!("{scope:?}").contains("recorders"));
        scope.add_counter(&WRR_RR_FALLBACK, 1, &[], &["", ""]);
        scope.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &[], &["", ""]);
        scope.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["s"], &[]);
        assert_eq!(own.take().len(), 3);
        assert_eq!(picky.0.take().len(), 3);
        // Another channel: only its own recorder, or none.
        let other = MetricsScope::for_channel(None, "dns:///other:1", "other:1");
        assert!(!other.is_enabled());
        other.add_counter(&WRR_RR_FALLBACK, 1, &[], &["", ""]);
        assert!(picky.0.take().is_empty());
    }

    #[test]
    fn descriptors_from_other_crates() {
        let d = MetricDescriptor::new("x", "d", "u", InstrumentKind::Counter, &[], &[]);
        assert!(!d.enabled_by_default);
        assert!(d.enabled_by_default(true).enabled_by_default);
        static DUP: MetricDescriptor = MetricDescriptor::new(
            "grpc.lb.wrr.rr_fallback",
            "",
            "",
            InstrumentKind::Counter,
            &[],
            &[],
        );
        let err = register_metric(&DUP).unwrap_err();
        assert_eq!(
            err.to_string(),
            "a metric named grpc.lb.wrr.rr_fallback is registered already"
        );
    }

    /// A disabled scope drops histograms and gauges too, and has an empty target.
    #[test]
    fn a_disabled_scope_records_nothing() {
        let off = MetricsScope::disabled();
        off.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &[], &[""]);
        off.record_gauge(&XDS_CLIENT_CONNECTED, 1, &[""], &[]);
        assert_eq!(off.target(), "");
        assert_eq!(
            format!("{off:?}"),
            "MetricsScope { enabled: false, target: \"\" }"
        );
    }

    /// A scope with a recorder names its target.
    #[test]
    fn a_scope_names_its_target() {
        let scope = MetricsScope::new(Arc::new(TestRecorder::default()), "dns:///a:1");
        assert_eq!(scope.target(), "dns:///a:1");
        assert!(format!("{scope:?}").contains("enabled: true"));
    }

    /// An experimental descriptor is off by default and keeps what it was given.
    #[test]
    fn experimental_descriptors_are_off() {
        let d = experimental(
            "x.y",
            "EXPERIMENTAL. z",
            "{z}",
            InstrumentKind::Gauge,
            &["a"],
            &[],
        );
        assert_eq!(
            (d.name, d.unit, d.kind),
            ("x.y", "{z}", InstrumentKind::Gauge)
        );
        assert!(!d.enabled_by_default);
    }
}
