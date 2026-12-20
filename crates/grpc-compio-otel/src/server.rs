//! Server metrics: a `CallObserver` recording A66's `grpc.server.*`
//! instruments.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Status;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};

use crate::attributes::{self, Methods};

/// Records [gRFC A66]'s server metrics for every call a server serves:
///
/// | Instrument | Kind | Unit | Attributes |
/// |---|---|---|---|
/// | `grpc.server.call.started` | counter | `{call}` | `grpc.method` |
/// | `grpc.server.call.duration` | histogram | `s` | `grpc.method`, `grpc.status` |
/// | `grpc.server.call.sent_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.status` |
/// | `grpc.server.call.rcvd_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.status` |
///
/// - `grpc.method` is the full method name without the leading `/`
///   (`package.Service/Method`) for methods the server registers (generated
///   services do: their [`Service::call_type`] knows them), and `other` for
///   the rest, as A66 asks, so that clients sending arbitrary paths can't
///   grow the metrics. [`record_all_methods`](Self::record_all_methods)
///   names every method instead. A core keeps up to 1024 distinct names;
///   past that, calls are recorded as `other`.
/// - `grpc.status` is the code's name, as `OK` or `DEADLINE_EXCEEDED`: the
///   status the client was sent, or `CANCELLED` when the client reset the
///   call.
/// - The sizes are each call's total of message bytes on the wire:
///   compressed when the call compresses, without the 5-byte prefixes,
///   metadata or HTTP/2 framing.
/// - The duration runs from when the call's request head arrived until
///   its status went out (or it was reset).
///
/// Beyond A66, it also records what the server's overload protection did
/// (see [`OverloadEvent`]), without attributes:
///
/// | Instrument | Kind | Unit |
/// |---|---|---|
/// | `grpc_compio.server.connection.refused` | counter | `{connection}` |
/// | `grpc_compio.server.call.queued` | counter | `{call}` |
/// | `grpc_compio.server.call.shed` | counter | `{call}` |
/// | `grpc_compio.server.call.over_memory_budget` | counter | `{call}` |
///
/// A shed call, and one that failed past the memory budget, is a call like
/// any other in the A66 instruments, with `grpc.status`
/// `RESOURCE_EXHAUSTED`.
///
/// Build one per core (it is `!Send`), from a [`Meter`] shared by all
/// cores:
///
/// ```
/// use grpc_compio::server::Server;
/// use grpc_compio_otel::OtelObserver;
///
/// let meter = opentelemetry::global::meter("grpc-compio");
/// let server = Server::builder().observer(OtelObserver::new(&meter));
/// ```
///
/// [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
/// [`Service::call_type`]: grpc_compio::server::Service::call_type
#[derive(Debug, Clone)]
pub struct OtelObserver {
    inner: Rc<Instruments>,
    all_methods: bool,
}

#[derive(Debug)]
struct Instruments {
    started: Counter<u64>,
    duration: Histogram<f64>,
    sent: Histogram<u64>,
    rcvd: Histogram<u64>,
    refused: Counter<u64>,
    queued: Counter<u64>,
    shed: Counter<u64>,
    over_budget: Counter<u64>,
    methods: Methods,
}

impl OtelObserver {
    /// An observer recording into instruments of `meter`.
    pub fn new(meter: &Meter) -> Self {
        let sizes = |name, description| {
            meter
                .u64_histogram(name)
                .with_description(description)
                .with_unit("By")
                .with_boundaries(attributes::size_buckets())
                .build()
        };
        OtelObserver {
            inner: Rc::new(Instruments {
                started: meter
                    .u64_counter("grpc.server.call.started")
                    .with_description(
                        "The total number of RPCs started, including those that have not completed.",
                    )
                    .with_unit("{call}")
                    .build(),
                duration: meter
                    .f64_histogram("grpc.server.call.duration")
                    .with_description(
                        "End-to-end time an RPC takes from the server transport's perspective.",
                    )
                    .with_unit("s")
                    .with_boundaries(attributes::latency_buckets())
                    .build(),
                sent: sizes(
                    "grpc.server.call.sent_total_compressed_message_size",
                    "Compressed message bytes sent per RPC, without gRPC or transport framing.",
                ),
                rcvd: sizes(
                    "grpc.server.call.rcvd_total_compressed_message_size",
                    "Compressed message bytes received per RPC, without gRPC or transport framing.",
                ),
                refused: meter
                    .u64_counter("grpc_compio.server.connection.refused")
                    .with_description(
                        "Connections closed at accept: their core served its most connections.",
                    )
                    .with_unit("{connection}")
                    .build(),
                queued: meter
                    .u64_counter("grpc_compio.server.call.queued")
                    .with_description("Calls that waited behind their connection's concurrency limit.")
                    .with_unit("{call}")
                    .build(),
                shed: meter
                    .u64_counter("grpc_compio.server.call.shed")
                    .with_description("Calls shed with RESOURCE_EXHAUSTED by overload protection.")
                    .with_unit("{call}")
                    .build(),
                over_budget: meter
                    .u64_counter("grpc_compio.server.call.over_memory_budget")
                    .with_description(
                        "Calls shed or failed with RESOURCE_EXHAUSTED past their core's memory budget for request messages.",
                    )
                    .with_unit("{call}")
                    .build(),
                methods: Methods::default(),
            }),
            all_methods: false,
        }
    }

    /// Names every method in `grpc.method`, also those the server doesn't
    /// register, instead of recording those as `other`. Only for servers
    /// whose callers can't send arbitrary method names.
    pub fn record_all_methods(mut self, all: bool) -> Self {
        self.all_methods = all;
        self
    }
}

impl CallObserver for OtelObserver {
    type Span = OtelSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> OtelSpan {
        let method = if self.all_methods || call.call_type().is_some() {
            self.inner.methods.get(call.path())
        } else {
            attributes::other_method()
        };
        self.inner.started.add(1, std::slice::from_ref(&method));
        OtelSpan {
            instruments: self.inner.clone(),
            method,
            sent: Cell::new(0),
            received: Cell::new(0),
        }
    }

    fn on_overload(&self, event: OverloadEvent) {
        let counter = match event {
            OverloadEvent::ConnectionRefused { .. } => &self.inner.refused,
            OverloadEvent::CallQueued { .. } => &self.inner.queued,
            OverloadEvent::CallShed { .. } => &self.inner.shed,
            OverloadEvent::CallOverMemoryBudget { .. } => &self.inner.over_budget,
            _ => return,
        };
        counter.add(1, &[]);
    }
}

/// One server call an [`OtelObserver`] follows.
#[derive(Debug)]
pub struct OtelSpan {
    instruments: Rc<Instruments>,
    method: KeyValue,
    sent: Cell<u64>,
    received: Cell<u64>,
}

impl CallSpan for OtelSpan {
    fn on_message_received_bytes(&self, size: usize) {
        self.received.set(self.received.get() + size as u64);
    }

    fn on_message_sent_bytes(&self, size: usize) {
        self.sent.set(self.sent.get() + size as u64);
    }

    fn on_end(self, status: &Status, elapsed: Duration) {
        let attributes = [self.method, attributes::status(status.code())];
        let instruments = &self.instruments;
        instruments
            .duration
            .record(elapsed.as_secs_f64(), &attributes);
        instruments.sent.record(self.sent.get(), &attributes);
        instruments.rcvd.record(self.received.get(), &attributes);
    }
}
