//! The scope, attributes and histogram buckets gRFCs A66 and A96 name.

use std::sync::Once;

use grpc_compio::{Code, rt};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, MeterProvider};

/// The instrumentation scope of every metric this crate records: the
/// nanometer handles' and the plain meter's alike. It has no version, as
/// nanometer's scopes have none, so both kinds land in one scope.
pub(crate) const SCOPE: &str = "grpc-compio";

/// The plain meter of `provider` that the cold metrics (load balancing,
/// xDS, per-slot gauges) are recorded in: scope [`SCOPE`].
pub(crate) fn meter<P: MeterProvider + ?Sized>(provider: &P) -> Meter {
    provider.meter(SCOPE)
}

/// The nanometer meter of `provider` that the call metrics are recorded
/// in: scope [`SCOPE`]. Calibrates the latency clock first.
pub(crate) fn nano_meter<P: MeterProvider + ?Sized>(provider: &P) -> nanometer::Meter {
    warm_clock();
    nanometer::Meter::new(provider, SCOPE)
}

/// Calibrates the clock nanometer's latency handles read (quanta's, once
/// per process), outside the simulator: the calibration busy-reads the
/// monotonic clock for 10 to 200 ms, which under compio-sim would move
/// virtual time by an amount the real machine decides. Done when an
/// observer is built, so never during a call; afterwards making a latency
/// handle reads no clock.
fn warm_clock() {
    static WARM: Once = Once::new();
    WARM.call_once(|| {
        rt::on_the_real_clock(|| {
            let _calibrated = quanta::Clock::new();
        });
    });
}

/// The full method name, without the leading `/`.
pub(crate) const METHOD: &str = "grpc.method";
/// The status code's name, as `OK` or `DEADLINE_EXCEEDED`.
pub(crate) const STATUS: &str = "grpc.status";
/// The channel's target.
pub(crate) const TARGET: &str = "grpc.target";
/// The server slot a metric was recorded on (opt in with
/// `OtelObserver::slot`; always on the `grpc.server.slot.*` metrics).
pub(crate) const SLOT: &str = "grpc.slot";
/// The name of the set of slots a metric was recorded on: with `grpc.slot`,
/// always (`OtelSlots`, and the call metrics with `OtelObserver::slot`).
pub(crate) const SLOTS: &str = "grpc.slots";
/// The optional labels the client attempt metrics take when asked for
/// (gRFC A66), as policies set them on their picks: the locality the
/// attempt went to (gRFC A78), and its xDS backend service (gRFC A89).
pub(crate) const ATTEMPT_LABELS: [&str; 2] = ["grpc.lb.locality", "grpc.lb.backend_service"];

/// The optional label of every client call, attempt and retry metric for
/// the application's own label of the call (gRFC A108).
pub(crate) const CUSTOM: &str = "grpc.client.call.custom";

/// The `grpc.method` of calls to methods that aren't registered: generic
/// calls on the client, unknown methods on the server (gRFC A66).
pub(crate) const OTHER: &str = "other";

/// The place of `name` in [`ATTEMPT_LABELS`].
pub(crate) fn attempt_label(name: &str) -> Option<usize> {
    ATTEMPT_LABELS.iter().position(|l| *l == name)
}

/// A66's buckets for sizes, in bytes.
pub(crate) const SIZE_BUCKETS: &[u64] = &[
    0, 1024, 2048, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864, 268435456,
    1073741824, 4294967296,
];

/// A96's buckets for the retries and hedges of a call.
pub(crate) const RETRY_BUCKETS: &[u64] = &[1, 2, 3, 4, 5];

/// A96's buckets for the transparent retries of a call.
pub(crate) const TRANSPARENT_RETRY_BUCKETS: &[u64] = &[1, 2, 3, 4, 5, 10];

/// The `grpc.status` attribute of `code`.
pub(crate) fn status(code: Code) -> KeyValue {
    KeyValue::new(STATUS, code_name(code))
}

/// The name gRPC gives `code` (`OK`, `CANCELLED`, ...).
pub(crate) fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// `target` in the canonical form gRFC A66 asks for, `scheme://[authority]/path`:
/// a target without a scheme gets the default `dns:///`.
pub(crate) fn canonical_target(target: String) -> String {
    if target.contains("://") || target.starts_with("unix:") {
        target
    } else {
        format!("dns:///{target}")
    }
}

#[cfg(test)]
mod tests;
