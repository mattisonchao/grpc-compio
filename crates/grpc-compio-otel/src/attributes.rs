//! The attributes and histogram buckets gRFCs A66 and A96 name.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use grpc_compio::Code;
use opentelemetry::{KeyValue, StringValue};

/// The full method name, without the leading `/`.
pub(crate) const METHOD: &str = "grpc.method";
/// The status code's name, as `OK` or `DEADLINE_EXCEEDED`.
pub(crate) const STATUS: &str = "grpc.status";
/// The channel's target.
pub(crate) const TARGET: &str = "grpc.target";
/// The core of a per-core server a metric was recorded on (opt in with
/// `OtelObserver::core`; always on the `grpc.server.core.*` metrics).
pub(crate) const CORE: &str = "grpc.core";
/// The optional labels the client attempt metrics take when asked for
/// (gRFC A66), as policies set them on their picks: the locality the
/// attempt went to (gRFC A78), and its xDS backend service (gRFC A89).
pub(crate) const ATTEMPT_LABELS: [&str; 2] = ["grpc.lb.locality", "grpc.lb.backend_service"];

/// The optional label of every client call, attempt and retry metric for
/// the application's own label of the call (gRFC A108).
pub(crate) const CUSTOM: &str = "grpc.client.call.custom";

/// The place of `name` in [`ATTEMPT_LABELS`].
pub(crate) fn attempt_label(name: &str) -> Option<usize> {
    ATTEMPT_LABELS.iter().position(|l| *l == name)
}

/// How many distinct method names one recorder keeps. Calls to other
/// methods are recorded as `other`, so that clients sending arbitrary paths
/// can't grow the metrics without bound.
const MAX_METHODS: usize = 1024;

/// A66's buckets for latencies, in seconds.
pub(crate) fn latency_buckets() -> Vec<f64> {
    vec![
        0.0, 0.00001, 0.00005, 0.0001, 0.0003, 0.0006, 0.0008, 0.001, 0.002, 0.003, 0.004, 0.005,
        0.006, 0.008, 0.01, 0.013, 0.016, 0.02, 0.025, 0.03, 0.04, 0.05, 0.065, 0.08, 0.1, 0.13,
        0.16, 0.2, 0.25, 0.3, 0.4, 0.5, 0.65, 0.8, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0,
    ]
}

/// A96's buckets for the retries and hedges of a call.
pub(crate) fn retry_buckets() -> Vec<f64> {
    vec![1.0, 2.0, 3.0, 4.0, 5.0]
}

/// A96's buckets for the transparent retries of a call.
pub(crate) fn transparent_retry_buckets() -> Vec<f64> {
    vec![1.0, 2.0, 3.0, 4.0, 5.0, 10.0]
}

/// A66's buckets for sizes, in bytes.
pub(crate) fn size_buckets() -> Vec<f64> {
    vec![
        0.0,
        1024.0,
        2048.0,
        4096.0,
        16384.0,
        65536.0,
        262144.0,
        1048576.0,
        4194304.0,
        16777216.0,
        67108864.0,
        268435456.0,
        1073741824.0,
        4294967296.0,
    ]
}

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

/// The `grpc.method` of calls to methods that aren't registered: generic
/// calls on the client, unknown methods on the server (gRFC A66).
pub(crate) fn other_method() -> KeyValue {
    KeyValue::new(METHOD, "other")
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

/// The `grpc.method` values one core has seen, so that each call clones a
/// pointer instead of copying its method name.
#[derive(Debug, Default)]
pub(crate) struct Methods(RefCell<HashMap<Box<str>, StringValue>>);

impl Methods {
    /// The `grpc.method` attribute of `path` (`/package.Service/Method`).
    pub(crate) fn get(&self, path: &str) -> KeyValue {
        let name = path.strip_prefix('/').unwrap_or(path);
        let mut methods = self.0.borrow_mut();
        let value = match methods.get(name) {
            Some(value) => value.clone(),
            None if methods.len() < MAX_METHODS => {
                let value = StringValue::from(Arc::<str>::from(name));
                methods.insert(name.into(), value.clone());
                value
            }
            None => StringValue::from("other"),
        };
        KeyValue::new(METHOD, value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn targets_get_a_scheme() {
        assert_eq!(
            canonical_target("example.com:443".into()),
            "dns:///example.com:443"
        );
        assert_eq!(canonical_target("dns:///a:1".into()), "dns:///a:1");
        assert_eq!(canonical_target("http://a:1".into()), "http://a:1");
        assert_eq!(canonical_target("unix:/tmp/s".into()), "unix:/tmp/s");
        assert_eq!(canonical_target("unix:///tmp/s".into()), "unix:///tmp/s");
    }

    #[test]
    fn method_names_are_capped() {
        let methods = Methods::default();
        assert_eq!(methods.get("/a.B/C").value.as_str(), "a.B/C");
        for i in 0..MAX_METHODS {
            methods.get(&format!("/s/m{i}"));
        }
        assert_eq!(methods.get("/s/new").value.as_str(), "other");
        assert_eq!(methods.get("/a.B/C").value.as_str(), "a.B/C");
    }

    #[test]
    fn status_names() {
        assert_eq!(
            status(Code::DeadlineExceeded).value.as_str(),
            "DEADLINE_EXCEEDED"
        );
        assert_eq!(code_name(Code::Ok), "OK");
        assert_eq!(code_name(Code::Unauthenticated), "UNAUTHENTICATED");
    }
}
