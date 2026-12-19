//! Server metrics: a `CallObserver` recording A66's `grpc.server.*`
//! instruments.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Status;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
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
/// `grpc.method` is the full method name without the leading `/`
/// (`package.Service/Method`). A core keeps up to 1024 distinct names;
/// calls to others are recorded as `other`. `grpc.status` is the code's
/// name, as `OK` or `DEADLINE_EXCEEDED`: the status the client was sent, or
/// `CANCELLED` when the client reset the call.
///
/// **The two size histograms record message counts, not bytes, for now:**
/// a [`CallSpan`] learns that a message was sent or received but not its
/// size, so each call records how many messages went each way. They will
/// record compressed bytes once the observer hooks carry sizes.
///
/// Build one per core (it is `!Send`), from a [`Meter`] shared by all
/// cores:
///
/// ```
/// use grpc_compio::transport::Server;
/// use grpc_compio_otel::OtelObserver;
///
/// let meter = opentelemetry::global::meter("grpc-compio");
/// let server = Server::builder().observer(OtelObserver::new(&meter));
/// ```
///
/// [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
#[derive(Debug, Clone)]
pub struct OtelObserver {
    inner: Rc<Instruments>,
}

#[derive(Debug)]
struct Instruments {
    started: Counter<u64>,
    duration: Histogram<f64>,
    sent: Histogram<f64>,
    rcvd: Histogram<f64>,
    methods: Methods,
}

impl OtelObserver {
    /// An observer recording into instruments of `meter`.
    pub fn new(meter: &Meter) -> Self {
        let sizes = |name, description| {
            meter
                .f64_histogram(name)
                .with_description(description)
                .with_unit("By")
                .with_boundaries(attributes::size_buckets())
                .build()
        };
        OtelObserver {
            inner: Rc::new(Instruments {
                started: meter
                    .u64_counter("grpc.server.call.started")
                    .with_description("Calls this server has begun to serve.")
                    .with_unit("{call}")
                    .build(),
                duration: meter
                    .f64_histogram("grpc.server.call.duration")
                    .with_description(
                        "How long each call took, from its request head arriving to its status going out.",
                    )
                    .with_unit("s")
                    .with_boundaries(attributes::latency_buckets())
                    .build(),
                sent: sizes(
                    "grpc.server.call.sent_total_compressed_message_size",
                    "What each call sent: for now a message count, as message sizes are not observed yet.",
                ),
                rcvd: sizes(
                    "grpc.server.call.rcvd_total_compressed_message_size",
                    "What each call received: for now a message count, as message sizes are not observed yet.",
                ),
                methods: Methods::default(),
            }),
        }
    }
}

impl CallObserver for OtelObserver {
    type Span = OtelSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> OtelSpan {
        let method = self.inner.methods.get(call.method());
        self.inner.started.add(1, std::slice::from_ref(&method));
        OtelSpan {
            instruments: self.inner.clone(),
            method,
            sent: Cell::new(0),
            received: Cell::new(0),
        }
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
    fn on_message_received(&self) {
        self.received.set(self.received.get() + 1);
    }

    fn on_message_sent(&self) {
        self.sent.set(self.sent.get() + 1);
    }

    fn on_end(self, status: &Status, elapsed: Duration) {
        let attributes = [self.method, attributes::status(status.code())];
        let instruments = &self.instruments;
        instruments
            .duration
            .record(elapsed.as_secs_f64(), &attributes);
        instruments.sent.record(self.sent.get() as f64, &attributes);
        instruments
            .rcvd
            .record(self.received.get() as f64, &attributes);
    }
}
