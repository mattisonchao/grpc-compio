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
                    "Connections closed at accept: their core served its most connections.",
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
                "Calls shed or failed with RESOURCE_EXHAUSTED past their core's memory budget for request messages.",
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
    sent: Cell<u64>,
    received: Cell<u64>,
    /// CSM's labels, for a CSM plugin's observer.
    #[cfg(feature = "csm")]
    csm: Option<crate::csm::CsmCall>,
}

impl ServerSpan {
    pub(crate) fn start(
        instruments: &Rc<Instruments>,
        call: &CallInfo<'_>,
        all_methods: bool,
    ) -> Self {
        let method = if all_methods || call.call_type().is_some() {
            instruments.methods.get(call.path())
        } else {
            attributes::other_method()
        };
        instruments.started.add(1, std::slice::from_ref(&method));
        ServerSpan {
            instruments: instruments.clone(),
            method,
            sent: Cell::new(0),
            received: Cell::new(0),
            #[cfg(feature = "csm")]
            csm: None,
        }
    }

    /// Adds CSM's labels to the call's metrics, with the client's from
    /// its request `metadata`.
    #[cfg(feature = "csm")]
    pub(crate) fn set_csm(
        &mut self,
        csm: crate::csm::CsmCall,
        metadata: &grpc_compio::metadata::MetadataMap,
    ) {
        csm.peer(metadata);
        self.csm = Some(csm);
    }

    pub(crate) fn received(&self, size: usize) {
        self.received.set(self.received.get() + size as u64);
    }

    pub(crate) fn sent(&self, size: usize) {
        self.sent.set(self.sent.get() + size as u64);
    }

    pub(crate) fn end(self, status: &Status, elapsed: Duration) {
        let all = [self.method, attributes::status(status.code())];
        #[cfg(feature = "csm")]
        let with_csm: Vec<KeyValue>;
        #[cfg_attr(not(feature = "csm"), allow(unused_mut))]
        let mut attributes = &all[..];
        #[cfg(feature = "csm")]
        if let Some(csm) = &self.csm {
            let mut labelled = all.to_vec();
            csm.add_to(&mut labelled, false);
            with_csm = labelled;
            attributes = &with_csm;
        }
        let instruments = &self.instruments;
        instruments
            .duration
            .record(elapsed.as_secs_f64(), attributes);
        instruments.sent.record(self.sent.get(), attributes);
        instruments.rcvd.record(self.received.get(), attributes);
    }
}
