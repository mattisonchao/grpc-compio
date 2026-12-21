//! The metrics gRPC defines: weighted round robin, pick first, subchannel, xDS client, outlier detection, TLS and TCP (gRFC A78, A79, A94, A91, A80).

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) const fn experimental(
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
// coverage: unreachable (a const fn run only in static initializers, at compile time)
pub(super) const fn tcp(
    name: &'static str,
    description: &'static str,
    unit: &'static str,
    kind: InstrumentKind,
) -> MetricDescriptor {
    experimental(name, description, unit, kind, &[], &NETWORK_LABELS)
}

/// The optional labels of every gRFC A80 TCP metric.
pub(super) const NETWORK_LABELS: [&str; 4] = [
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
