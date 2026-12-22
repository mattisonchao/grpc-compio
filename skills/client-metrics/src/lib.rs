//! go-grpc-prometheus's client metrics, built from grpc-compio's client
//! call observers: the example of the client-metrics skill.
//!
//! [`ClientMetrics`] is a [`CallObserver`], set on a channel with
//! `channel.observer(metrics.clone())`. For each call it reads the call's
//! kind ([`CallInfo::call_type`], known for generated clients), counts the
//! start, counts the messages sent and received, and takes the status and
//! time at its end ([`CallSpan::on_end`]). [`ClientMetrics::render`] writes them in the
//! Prometheus text format under go-grpc-prometheus's names:
//!
//! | Metric | Kind | Labels |
//! |---|---|---|
//! | `grpc_client_started_total` | counter | `grpc_type`, `grpc_service`, `grpc_method` |
//! | `grpc_client_msg_sent_total` | counter | same |
//! | `grpc_client_msg_received_total` | counter | same |
//! | `grpc_client_handled_total` | counter | same, and `grpc_code` |
//! | `grpc_client_handling_seconds` | histogram | `grpc_type`, `grpc_service`, `grpc_method` |
//!
//! The store is plain and per slot, to keep the example free of a metrics
//! library; with one (such as the `prometheus` crate), record into its
//! counters and histograms at the same points instead.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::service::{CallInfo, CallObserver, CallSpan, CallType};
use grpc_compio::{Code, Status};

/// The bucket bounds of `grpc_client_handling_seconds`, in seconds: the
/// Prometheus client libraries' default buckets.
pub const BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// `grpc_type`, `grpc_service` and `grpc_method` of a call.
type Labels = (&'static str, String, String);

#[derive(Default)]
struct Histogram {
    /// Observations at or below each bound of [`BUCKETS`] (not cumulative).
    buckets: [u64; BUCKETS.len()],
    count: u64,
    sum: f64,
}

#[derive(Default)]
struct Store {
    started: BTreeMap<Labels, u64>,
    sent: BTreeMap<Labels, u64>,
    received: BTreeMap<Labels, u64>,
    handled: BTreeMap<(Labels, &'static str), u64>,
    handling: BTreeMap<Labels, Histogram>,
}

/// The client metrics of one slot. Cheap to clone: clones share the store.
#[derive(Clone, Default)]
pub struct ClientMetrics {
    store: Rc<RefCell<Store>>,
}

impl ClientMetrics {
    /// An empty store.
    pub fn new() -> Self {
        ClientMetrics::default()
    }

    /// The value of the counter `name` (one of the `_total` names) for
    /// calls to `path` (`/pkg.Service/Method`), with `grpc_code` for
    /// `grpc_client_handled_total`.
    pub fn counter(&self, name: &str, path: &str, code: Option<Code>) -> u64 {
        let store = self.store.borrow();
        let matches = |labels: &Labels| path_of(labels) == path;
        let sum = |map: &BTreeMap<Labels, u64>| {
            map.iter().filter(|(l, _)| matches(l)).map(|(_, n)| n).sum()
        };
        match name {
            "grpc_client_started_total" => sum(&store.started),
            "grpc_client_msg_sent_total" => sum(&store.sent),
            "grpc_client_msg_received_total" => sum(&store.received),
            "grpc_client_handled_total" => store
                .handled
                .iter()
                .filter(|((l, c), _)| matches(l) && code.is_none_or(|code| *c == code_name(code)))
                .map(|(_, n)| n)
                .sum(),
            _ => 0,
        }
    }

    /// Every metric, in the Prometheus text format.
    pub fn render(&self) -> String {
        let store = self.store.borrow();
        let mut out = String::new();
        let counters = [
            (
                "grpc_client_started_total",
                "RPCs started by the client.",
                &store.started,
            ),
            (
                "grpc_client_msg_sent_total",
                "Messages the client sent.",
                &store.sent,
            ),
            (
                "grpc_client_msg_received_total",
                "Messages the client received.",
                &store.received,
            ),
        ];
        for (name, help, map) in counters {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter");
            for (labels, n) in map {
                let _ = writeln!(out, "{name}{{{}}} {n}", label_text(labels, None));
            }
        }
        let name = "grpc_client_handled_total";
        let _ = writeln!(
            out,
            "# HELP {name} RPCs the client completed, by status code.\n# TYPE {name} counter"
        );
        for ((labels, code), n) in &store.handled {
            let _ = writeln!(out, "{name}{{{}}} {n}", label_text(labels, Some(code)));
        }
        let name = "grpc_client_handling_seconds";
        let _ = writeln!(
            out,
            "# HELP {name} How long the client's RPCs took, until they ended.\n# TYPE {name} histogram"
        );
        for (labels, h) in &store.handling {
            let text = label_text(labels, None);
            let mut cumulative = 0;
            for (bound, n) in BUCKETS.iter().zip(h.buckets) {
                cumulative += n;
                let _ = writeln!(out, "{name}_bucket{{{text},le=\"{bound}\"}} {cumulative}");
            }
            let _ = writeln!(out, "{name}_bucket{{{text},le=\"+Inf\"}} {}", h.count);
            let _ = writeln!(out, "{name}_sum{{{text}}} {}", h.sum);
            let _ = writeln!(out, "{name}_count{{{text}}} {}", h.count);
        }
        out
    }

    fn add(&self, map: fn(&mut Store) -> &mut BTreeMap<Labels, u64>, labels: &Labels) {
        let mut store = self.store.borrow_mut();
        *map(&mut store).entry(labels.clone()).or_insert(0) += 1;
    }

    fn end(&self, labels: &Labels, status: &Status, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        let mut store = self.store.borrow_mut();
        *store
            .handled
            .entry((labels.clone(), code_name(status.code())))
            .or_insert(0) += 1;
        let h = store.handling.entry(labels.clone()).or_default();
        if let Some(i) = BUCKETS.iter().position(|bound| seconds <= *bound) {
            h.buckets[i] += 1;
        }
        h.count += 1;
        h.sum += seconds;
    }
}

/// Counts every call on the channels it is set on: `channel.observer(metrics.clone())`.
impl CallObserver for ClientMetrics {
    type Span = CallMetrics;

    fn on_start(&self, call: &CallInfo<'_>) -> CallMetrics {
        let path = call.path();
        let (service, method) = path
            .strip_prefix('/')
            .and_then(|p| p.rsplit_once('/'))
            .unwrap_or(("unknown", path));
        let labels: Labels = (type_name(call.call_type()), service.into(), method.into());
        self.add(|s| &mut s.started, &labels);
        CallMetrics {
            metrics: self.clone(),
            labels,
        }
    }
}

/// One call's metrics: its messages and its end.
pub struct CallMetrics {
    metrics: ClientMetrics,
    labels: Labels,
}

impl CallSpan for CallMetrics {
    /// Each request message the application sent, once (a retry's replay
    /// doesn't count again).
    fn on_request_message(&self, _message: &[u8]) {
        self.metrics.add(|s| &mut s.sent, &self.labels);
    }

    /// Each response message it got.
    fn on_response_message(&self, _message: &[u8]) {
        self.metrics.add(|s| &mut s.received, &self.labels);
    }

    /// Once per call, with the status the caller gets, and the time since
    /// the call was made.
    fn on_end(self, status: &Status, elapsed: Duration) {
        self.metrics.end(&self.labels, status, elapsed);
    }
}

/// go-grpc-prometheus's `grpc_type` values.
fn type_name(kind: Option<CallType>) -> &'static str {
    match kind {
        Some(CallType::Unary) => "unary",
        Some(CallType::ClientStreaming) => "client_stream",
        Some(CallType::ServerStreaming) => "server_stream",
        Some(CallType::BidiStreaming) => "bidi_stream",
        // A call not made by a generated client.
        _ => "unknown",
    }
}

/// The code as grpc-go spells it, which go-grpc-prometheus's `grpc_code`
/// uses (note `Canceled`).
pub fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "Canceled",
        Code::Unknown => "Unknown",
        Code::InvalidArgument => "InvalidArgument",
        Code::DeadlineExceeded => "DeadlineExceeded",
        Code::NotFound => "NotFound",
        Code::AlreadyExists => "AlreadyExists",
        Code::PermissionDenied => "PermissionDenied",
        Code::ResourceExhausted => "ResourceExhausted",
        Code::FailedPrecondition => "FailedPrecondition",
        Code::Aborted => "Aborted",
        Code::OutOfRange => "OutOfRange",
        Code::Unimplemented => "Unimplemented",
        Code::Internal => "Internal",
        Code::Unavailable => "Unavailable",
        Code::DataLoss => "DataLoss",
        Code::Unauthenticated => "Unauthenticated",
    }
}

fn path_of(labels: &Labels) -> String {
    format!("/{}/{}", labels.1, labels.2)
}

fn label_text(labels: &Labels, code: Option<&str>) -> String {
    let (kind, service, method) = labels;
    let mut text = String::new();
    if let Some(code) = code {
        let _ = write!(text, "grpc_code=\"{code}\",");
    }
    let _ = write!(
        text,
        "grpc_method=\"{method}\",grpc_service=\"{service}\",grpc_type=\"{kind}\""
    );
    text
}
