//! Server metrics: the server side of [`OtelObserver`](crate::OtelObserver),
//! recording A66's `grpc.server.*` instruments and the server's overload
//! counters.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Status;
use grpc_compio::service::{CallInfo, OverloadEvent};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};

use crate::attributes::{self, Methods};

#[derive(Debug)]
pub(crate) struct Instruments {
    started: Counter<u64>,
    duration: Histogram<f64>,
    sent: Histogram<u64>,
    rcvd: Histogram<u64>,
    refused: Counter<u64>,
    queued: Counter<u64>,
    shed: Counter<u64>,
    over_budget: Counter<u64>,
    queued_cancelled: Counter<u64>,
    methods: Methods,
}

impl Instruments {
    /// The server instruments of `meter`.
    pub(crate) fn new(meter: &Meter) -> Self {
        let sizes = |name, description| {
            meter
                .u64_histogram(name)
                .with_description(description)
                .with_unit("By")
                .with_boundaries(attributes::size_buckets())
                .build()
        };
        let calls = |name, description| {
            meter
                .u64_counter(name)
                .with_description(description)
                .with_unit("{call}")
                .build()
        };
        Instruments {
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
                    "Connections closed at accept: their slot served its most connections.",
                )
                .with_unit("{connection}")
                .build(),
            queued: calls(
                "grpc_compio.server.call.queued",
                "Calls that waited behind their connection's concurrency limit.",
            ),
            shed: calls(
                "grpc_compio.server.call.shed",
                "Calls shed with RESOURCE_EXHAUSTED by overload protection.",
            ),
            over_budget: calls(
                "grpc_compio.server.call.over_memory_budget",
                "Calls shed or failed with RESOURCE_EXHAUSTED past their slot's memory budget for request messages.",
            ),
            queued_cancelled: calls(
                "grpc_compio.server.call.queued_cancelled",
                "Calls the client cancelled while they waited behind their connection's concurrency limit.",
            ),
            methods: Methods::default(),
        }
    }

    /// Counts what the server's overload protection did.
    pub(crate) fn overload(&self, event: OverloadEvent) {
        let counter = match event {
            OverloadEvent::ConnectionRefused { .. } => &self.refused,
            OverloadEvent::CallQueued { .. } => &self.queued,
            OverloadEvent::CallShed { .. } => &self.shed,
            OverloadEvent::CallOverMemoryBudget { .. } => &self.over_budget,
            OverloadEvent::QueuedCallCancelled { .. } => &self.queued_cancelled,
            _ => return, // coverage: unreachable (no other event; non_exhaustive)
        };
        counter.add(1, &[]);
    }
}

/// One server call.
#[derive(Debug)]
pub(crate) struct ServerSpan {
    instruments: Rc<Instruments>,
    method: KeyValue,
    /// `grpc.slot`, when the observer records it.
    slot: Option<KeyValue>,
    sent: Cell<u64>,
    received: Cell<u64>,
}

impl ServerSpan {
    pub(crate) fn start(
        instruments: &Rc<Instruments>,
        call: &CallInfo<'_>,
        all_methods: bool,
        slot: Option<KeyValue>,
    ) -> Self {
        let method = if all_methods || call.call_type().is_some() {
            instruments.methods.get(call.path())
        } else {
            attributes::other_method()
        };
        match &slot {
            Some(slot) => instruments.started.add(1, &[method.clone(), slot.clone()]),
            None => instruments.started.add(1, std::slice::from_ref(&method)),
        }
        ServerSpan {
            instruments: instruments.clone(),
            method,
            slot,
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
        let status = attributes::status(status.code());
        let record = |attributes: &[KeyValue]| {
            let instruments = &self.instruments;
            instruments
                .duration
                .record(elapsed.as_secs_f64(), attributes);
            instruments.sent.record(self.sent.get(), attributes);
            instruments.rcvd.record(self.received.get(), attributes);
        };
        match &self.slot {
            Some(slot) => record(&[self.method.clone(), status, slot.clone()]),
            None => record(&[self.method.clone(), status]),
        }
    }
}
