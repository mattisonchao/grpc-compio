//! Server metrics: the server side of [`OtelObserver`](crate::OtelObserver),
//! recording A66's `grpc.server.*` instruments and the server's overload
//! counters into this slot's nanometer handles.

use std::cell::{Cell, OnceCell};
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::service::{CallInfo, OverloadEvent};
use grpc_compio::{Code, Status};
use nanometer::{CounterDef, HistogramDef, LatencyDef, LocalCounter, LocalHistogram, LocalLatency};
use opentelemetry::KeyValue;

use crate::attributes::{self, SIZE_BUCKETS};
use crate::series::{self, Cache, Interner};

const STARTED: CounterDef = CounterDef::new("grpc.server.call.started")
    .unit("{call}")
    .description("The total number of RPCs started, including those that have not completed.");
const DURATION: LatencyDef = LatencyDef::new("grpc.server.call.duration")
    .description("End-to-end time an RPC takes from the server transport's perspective.");
const SENT: HistogramDef = HistogramDef::new("grpc.server.call.sent_total_compressed_message_size")
    .unit("By")
    .description("Compressed message bytes sent per RPC, without gRPC or transport framing.")
    .buckets(SIZE_BUCKETS);
const RCVD: HistogramDef = HistogramDef::new("grpc.server.call.rcvd_total_compressed_message_size")
    .unit("By")
    .description("Compressed message bytes received per RPC, without gRPC or transport framing.")
    .buckets(SIZE_BUCKETS);
const REFUSED: CounterDef = CounterDef::new("grpc_compio.server.connection.refused")
    .unit("{connection}")
    .description("Connections closed at accept: their slot served its most connections.");
const QUEUED: CounterDef = CounterDef::new("grpc_compio.server.call.queued")
    .unit("{call}")
    .description("Calls that waited behind their connection's concurrency limit.");
const SHED: CounterDef = CounterDef::new("grpc_compio.server.call.shed")
    .unit("{call}")
    .description("Calls shed with RESOURCE_EXHAUSTED by overload protection.");
const OVER_BUDGET: CounterDef = CounterDef::new("grpc_compio.server.call.over_memory_budget")
    .unit("{call}")
    .description(
        "Calls shed or failed with RESOURCE_EXHAUSTED past their slot's memory budget for request messages.",
    );
const QUEUED_CANCELLED: CounterDef = CounterDef::new("grpc_compio.server.call.queued_cancelled")
    .unit("{call}")
    .description(
        "Calls the client cancelled while they waited behind their connection's concurrency limit.",
    );

/// What a call records as it ends, for one method and status.
struct Ended {
    duration: LocalLatency,
    sent: LocalHistogram,
    rcvd: LocalHistogram,
}

/// One server observer's handles: one slot's.
pub(crate) struct Instruments {
    meter: nanometer::Meter,
    /// `grpc.slots` and `grpc.slot`, when the observer records them: the
    /// one place the call metrics' slot labels are made.
    slot: Vec<KeyValue>,
    methods: Interner,
    started: Cache<u32, LocalCounter>,
    ended: Cache<(u32, Code), Ended>,
    /// The overload counters, made on their first event.
    overload: [OnceCell<LocalCounter>; 5],
}

impl std::fmt::Debug for Instruments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Instruments")
            .field("slot", &self.slot)
            .finish_non_exhaustive()
    }
}

impl Instruments {
    /// The server handles of `meter`, with the slot labels `slot` (none, or
    /// `grpc.slots` and `grpc.slot`).
    pub(crate) fn new(meter: nanometer::Meter, slot: Vec<KeyValue>) -> Self {
        Instruments {
            meter,
            slot,
            methods: Interner::default(),
            started: Cache::default(),
            ended: Cache::default(),
            overload: Default::default(),
        }
    }

    /// The same meter's handles, recording the slot labels `slot`.
    pub(crate) fn with_slot(&self, slot: [KeyValue; 2]) -> Self {
        Instruments::new(self.meter.clone(), slot.to_vec())
    }

    /// The attributes of a series of `metric`: `extra` then the slot labels
    /// when recorded; the overflow attribute instead of `extra` for `None`
    /// (a series past this observer's bound) and past the process's
    /// ([`series::admit`]).
    fn attributes(&self, metric: &'static str, extra: Option<Vec<KeyValue>>) -> Vec<KeyValue> {
        let with_slot = |mut attributes: Vec<KeyValue>| {
            attributes.extend(self.slot.iter().cloned());
            attributes
        };
        extra
            .and_then(|extra| series::admit(metric, with_slot(extra)))
            .unwrap_or_else(|| with_slot(series::overflow().into()))
    }

    /// Counts what the server's overload protection did.
    pub(crate) fn overload(&self, event: OverloadEvent) {
        let (i, def) = match event {
            OverloadEvent::ConnectionRefused { .. } => (0, REFUSED),
            OverloadEvent::CallQueued { .. } => (1, QUEUED),
            OverloadEvent::CallShed { .. } => (2, SHED),
            OverloadEvent::CallOverMemoryBudget { .. } => (3, OVER_BUDGET),
            OverloadEvent::QueuedCallCancelled { .. } => (4, QUEUED_CANCELLED),
            _ => return, // coverage: unreachable (no other event; non_exhaustive)
        };
        self.overload[i]
            .get_or_init(|| self.meter.counter(def, &[]))
            .add(1);
    }
}

/// One server call.
#[derive(Debug)]
pub(crate) struct ServerSpan {
    instruments: Rc<Instruments>,
    method: u32,
    sent: Cell<u64>,
    received: Cell<u64>,
}

impl ServerSpan {
    pub(crate) fn start(
        instruments: &Rc<Instruments>,
        call: &CallInfo<'_>,
        all_methods: bool,
    ) -> Self {
        let method = if all_methods || call.call_type().is_some() {
            instruments.methods.method_id(call.path())
        } else {
            series::OTHER_METHOD
        };
        let i = instruments;
        i.started.with(
            Some(method),
            |key| {
                let method = key.map(|&m| vec![i.methods.method(m)]);
                i.meter
                    .counter(STARTED, &i.attributes("grpc.server.call.started", method))
            },
            |started| started.add(1),
        );
        ServerSpan {
            instruments: instruments.clone(),
            method,
            sent: Cell::new(0),
            received: Cell::new(0),
        }
    }

    pub(crate) fn received(&self, size: usize) {
        self.received.set(self.received.get() + size as u64);
    }

    pub(crate) fn sent(&self, size: usize) {
        self.sent.set(self.sent.get() + size as u64);
    }

    pub(crate) fn end(self, status: &Status, elapsed: Duration) {
        let i = &self.instruments;
        i.ended.with(
            Some((self.method, status.code())),
            |key| {
                let extra =
                    key.map(|&(m, code)| vec![i.methods.method(m), attributes::status(code)]);
                let attributes = i.attributes("grpc.server.call.duration", extra);
                Ended {
                    duration: i.meter.latency(DURATION, &attributes),
                    sent: i.meter.histogram(SENT, &attributes),
                    rcvd: i.meter.histogram(RCVD, &attributes),
                }
            },
            |ended| {
                ended.duration.record(elapsed);
                ended.sent.record(self.sent.get());
                ended.rcvd.record(self.received.get());
            },
        );
    }
}
