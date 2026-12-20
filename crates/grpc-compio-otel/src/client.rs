//! Client metrics: the client side of [`OtelObserver`](crate::OtelObserver),
//! recording A66's `grpc.client.*` instruments, and A96's retry instruments
//! when asked.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::client::RetryStats;
use grpc_compio::service::CallInfo;
use grpc_compio::{Status, rt};
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::{KeyValue, StringValue};

use crate::attributes::{self, Methods};

/// `grpc.client.call.retries` (gRFC A96).
const RETRIES: &str = "grpc.client.call.retries";
/// `grpc.client.call.transparent_retries` (gRFC A96).
const TRANSPARENT_RETRIES: &str = "grpc.client.call.transparent_retries";
/// `grpc.client.call.hedges` (gRFC A96).
const HEDGES: &str = "grpc.client.call.hedges";
/// `grpc.client.call.retry_delay` (gRFC A96).
const RETRY_DELAY: &str = "grpc.client.call.retry_delay";

/// Which of the instruments that are off by default are on.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Enabled {
    retries: bool,
    transparent_retries: bool,
    hedges: bool,
    retry_delay: bool,
    /// Per entry of [`attributes::ATTEMPT_LABELS`], whether the attempt
    /// metrics take that optional label.
    labels: [bool; attributes::ATTEMPT_LABELS.len()],
    /// Whether every call, attempt and retry metric takes the optional
    /// `grpc.client.call.custom` (gRFC A108).
    custom: bool,
}

impl Enabled {
    fn any_label(self) -> bool {
        self.labels.contains(&true)
    }

    fn any_retry(self) -> bool {
        self.retries || self.transparent_retries || self.hedges || self.retry_delay
    }

    /// Turns on the instruments named that are off by default; other names
    /// change nothing.
    pub(crate) fn metrics<'a>(&mut self, names: impl IntoIterator<Item = &'a str>) {
        for name in names {
            match name {
                RETRIES => self.retries = true,
                TRANSPARENT_RETRIES => self.transparent_retries = true,
                HEDGES => self.hedges = true,
                RETRY_DELAY => self.retry_delay = true,
                _ => {}
            }
        }
    }

    /// Turns on the optional labels named; other names change nothing.
    pub(crate) fn labels<'a>(&mut self, names: impl IntoIterator<Item = &'a str>) {
        for name in names {
            if let Some(i) = attributes::attempt_label(name) {
                self.labels[i] = true;
            } else if name == attributes::CUSTOM {
                self.custom = true;
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct Instruments {
    target: StringValue,
    attempt_started: Counter<u64>,
    attempt_duration: Histogram<f64>,
    attempt_sent: Histogram<u64>,
    attempt_rcvd: Histogram<u64>,
    call_duration: Histogram<f64>,
    call_retries: Histogram<u64>,
    call_transparent_retries: Histogram<u64>,
    call_hedges: Histogram<u64>,
    call_retry_delay: Histogram<f64>,
    methods: Methods,
}

impl Instruments {
    /// The client instruments of `meter`, with `grpc.target` set to
    /// `target` (made canonical).
    pub(crate) fn new(meter: &Meter, target: String) -> Self {
        let duration = |name, description| {
            meter
                .f64_histogram(name)
                .with_description(description)
                .with_unit("s")
                .with_boundaries(attributes::latency_buckets())
                .build()
        };
        let counts = |name, description, unit, boundaries| {
            meter
                .u64_histogram(name)
                .with_description(description)
                .with_unit(unit)
                .with_boundaries(boundaries)
                .build()
        };
        let sizes = |name, description| {
            meter
                .u64_histogram(name)
                .with_description(description)
                .with_unit("By")
                .with_boundaries(attributes::size_buckets())
                .build()
        };
        Instruments {
            target: StringValue::from(attributes::canonical_target(target)),
            attempt_started: meter
                .u64_counter("grpc.client.attempt.started")
                .with_description(
                    "The total number of RPC attempts started, including those that have not completed.",
                )
                .with_unit("{attempt}")
                .build(),
            attempt_duration: duration(
                "grpc.client.attempt.duration",
                "End-to-end time taken to complete an RPC attempt, including picking a connection.",
            ),
            attempt_sent: sizes(
                "grpc.client.attempt.sent_total_compressed_message_size",
                "Compressed request message bytes sent per RPC attempt, without gRPC or transport framing.",
            ),
            attempt_rcvd: sizes(
                "grpc.client.attempt.rcvd_total_compressed_message_size",
                "Compressed response message bytes received per RPC attempt, without gRPC or transport framing.",
            ),
            call_duration: duration(
                "grpc.client.call.duration",
                "End-to-end time the gRPC library takes to complete an RPC, from the application's perspective.",
            ),
            call_retries: counts(
                RETRIES,
                "Number of retries during the client call. If there were no retries, 0 is not reported.",
                "{retry}",
                attributes::retry_buckets(),
            ),
            call_transparent_retries: counts(
                TRANSPARENT_RETRIES,
                "Number of transparent retries during the client call. If there were no transparent retries, 0 is not reported.",
                "{transparent_retry}",
                attributes::transparent_retry_buckets(),
            ),
            call_hedges: counts(
                HEDGES,
                "Number of hedges during the client call. If there were no hedges, 0 is not reported.",
                "{hedge}",
                attributes::retry_buckets(),
            ),
            call_retry_delay: duration(
                RETRY_DELAY,
                "Total time of delay while there is no active attempt during the client call.",
            ),
            methods: Methods::default(),
        }
    }

    /// The `grpc.target` recorded.
    pub(crate) fn target(&self) -> &str {
        self.target.as_str()
    }
}

/// One attempt of a call, while it runs.
#[derive(Clone, Copy, Debug)]
struct Attempt {
    start: Instant,
    sent: u64,
    rcvd: u64,
}

/// One client call, from its start until its status is delivered.
#[derive(Debug)]
pub(crate) struct ClientSpan {
    instruments: Rc<Instruments>,
    method: KeyValue,
    /// When the call started: the first attempt's start too.
    start: Instant,
    attempt: Cell<Attempt>,
    enabled: Enabled,
    /// What the call's attempts came to, once it ends.
    retry_stats: Cell<RetryStats>,
    /// The enabled optional labels the pick of the attempt running now
    /// set, per entry of [`attributes::ATTEMPT_LABELS`].
    labels: RefCell<[Option<StringValue>; attributes::ATTEMPT_LABELS.len()]>,
    /// `grpc.client.call.custom`, when enabled (gRFC A108).
    custom: Option<KeyValue>,
    /// CSM's labels, for a CSM plugin's observer.
    #[cfg(feature = "csm")]
    csm: Option<crate::csm::CsmCall>,
}

impl ClientSpan {
    pub(crate) fn start(
        instruments: &Rc<Instruments>,
        call: &CallInfo<'_>,
        all_methods: bool,
        enabled: Enabled,
    ) -> Self {
        // Generated clients name their method (a call type); generic calls
        // are `other`, as A66 asks.
        let method = if all_methods || call.call_type().is_some() {
            instruments.methods.get(call.path())
        } else {
            attributes::other_method()
        };
        let start = rt::now();
        let span = ClientSpan {
            instruments: instruments.clone(),
            method,
            start,
            attempt: Cell::new(Attempt {
                start,
                sent: 0,
                rcvd: 0,
            }),
            enabled,
            retry_stats: Cell::default(),
            labels: RefCell::default(),
            custom: enabled.custom.then(|| {
                let label = call.telemetry_label().unwrap_or_default();
                KeyValue::new(attributes::CUSTOM, label.to_owned())
            }),
            #[cfg(feature = "csm")]
            csm: None,
        };
        span.count_attempt();
        span
    }

    fn target(&self) -> KeyValue {
        KeyValue::new(attributes::TARGET, self.instruments.target.clone())
    }

    /// `grpc.client.call.custom` when enabled, and how many attributes it
    /// adds: a filler and 0 otherwise.
    fn custom(&self) -> (KeyValue, usize) {
        match &self.custom {
            Some(custom) => (custom.clone(), 1),
            None => (KeyValue::new("", ""), 0),
        }
    }

    fn count_attempt(&self) {
        let (custom, n) = self.custom();
        let attributes = [self.method.clone(), self.target(), custom];
        self.instruments
            .attempt_started
            .add(1, &attributes[..2 + n]);
    }

    pub(crate) fn sent(&self, size: usize) {
        let mut attempt = self.attempt.get();
        attempt.sent += size as u64;
        self.attempt.set(attempt);
    }

    pub(crate) fn received(&self, size: usize) {
        let mut attempt = self.attempt.get();
        attempt.rcvd += size as u64;
        self.attempt.set(attempt);
    }

    /// The pick of the attempt running now set the optional label `key`.
    pub(crate) fn optional_label(&self, key: &str, value: &str) {
        #[cfg(feature = "csm")]
        if let Some(csm) = &self.csm {
            csm.optional_label(key, value);
        }
        if let Some(i) = attributes::attempt_label(key)
            && self.enabled.labels[i]
        {
            self.labels.borrow_mut()[i] = Some(StringValue::from(value.to_owned()));
        }
    }

    /// Adds CSM's labels to the attempt metrics.
    #[cfg(feature = "csm")]
    pub(crate) fn set_csm(&mut self, csm: crate::csm::CsmCall) {
        self.csm = Some(csm);
    }

    /// The peer's metadata arrived: its response headers, or the trailers
    /// of a Trailers-Only response.
    #[cfg(feature = "csm")]
    pub(crate) fn peer(&self, metadata: &grpc_compio::metadata::MetadataMap) {
        if let Some(csm) = &self.csm {
            csm.peer(metadata);
        }
    }

    /// An attempt ended with `status` and another one starts.
    pub(crate) fn attempt_end(&self, status: &Status) {
        let now = self.end_attempt(status);
        *self.labels.borrow_mut() = Default::default();
        #[cfg(feature = "csm")]
        if let Some(csm) = &self.csm {
            csm.next_attempt();
        }
        self.count_attempt();
        self.attempt.set(Attempt {
            start: now,
            sent: 0,
            rcvd: 0,
        });
    }

    pub(crate) fn retry_stats(&self, stats: RetryStats) {
        self.retry_stats.set(stats);
    }

    /// Records the attempt running now as ended with `status`; returns when.
    fn end_attempt(&self, status: &Status) -> Instant {
        let now = rt::now();
        let attempt = self.attempt.get();
        // The required attributes, then the optional labels asked for (empty
        // when the pick set none), packed at the front.
        let mut all: [KeyValue; 4 + attributes::ATTEMPT_LABELS.len()] =
            std::array::from_fn(|_| KeyValue::new("", ""));
        all[0] = self.method.clone();
        all[1] = self.target();
        all[2] = attributes::status(status.code());
        let mut len = 3;
        if self.enabled.any_label() {
            let values = self.labels.borrow();
            for (i, name) in attributes::ATTEMPT_LABELS.iter().enumerate() {
                if self.enabled.labels[i] {
                    let value = values[i].clone().unwrap_or_else(|| StringValue::from(""));
                    all[len] = KeyValue::new(*name, value);
                    len += 1;
                }
            }
        }
        if let Some(custom) = &self.custom {
            all[len] = custom.clone();
            len += 1;
        }
        #[cfg(feature = "csm")]
        let with_csm: Vec<KeyValue>;
        #[cfg_attr(not(feature = "csm"), allow(unused_mut))]
        let mut attributes = &all[..len];
        #[cfg(feature = "csm")]
        if let Some(csm) = &self.csm {
            let mut labelled = attributes.to_vec();
            csm.add_to(&mut labelled, true);
            with_csm = labelled;
            attributes = &with_csm;
        }
        let instruments = &self.instruments;
        let elapsed = now.saturating_duration_since(attempt.start).as_secs_f64();
        instruments.attempt_duration.record(elapsed, attributes);
        instruments.attempt_sent.record(attempt.sent, attributes);
        instruments.attempt_rcvd.record(attempt.rcvd, attributes);
        now
    }

    /// Records the last attempt and the call as ended with `status`. The
    /// call's duration is measured from the span's own start, so a call of
    /// one attempt has the attempt's duration.
    pub(crate) fn end(self, status: &Status) {
        let now = self.end_attempt(status);
        let elapsed = now.saturating_duration_since(self.start);
        let (custom, n) = self.custom();
        let attributes = [
            self.method.clone(),
            self.target(),
            attributes::status(status.code()),
            custom,
        ];
        self.instruments
            .call_duration
            .record(elapsed.as_secs_f64(), &attributes[..3 + n]);
        if self.enabled.any_retry() {
            self.record_retries();
        }
    }

    /// Records what the call's attempts came to (gRFC A96): each count
    /// only when it isn't zero, the delay always.
    fn record_retries(&self) {
        let stats = self.retry_stats.get();
        let (custom, n) = self.custom();
        let attributes = [self.method.clone(), self.target(), custom];
        let attributes = &attributes[..2 + n];
        let instruments = &self.instruments;
        let enabled = self.enabled;
        let counts = [
            (enabled.retries, stats.retries, &instruments.call_retries),
            (
                enabled.transparent_retries,
                stats.transparent_retries,
                &instruments.call_transparent_retries,
            ),
            (enabled.hedges, stats.hedges, &instruments.call_hedges),
        ];
        for (on, count, histogram) in counts {
            if on && count > 0 {
                histogram.record(u64::from(count), attributes);
            }
        }
        if enabled.retry_delay {
            let delay = stats.retry_delay.as_secs_f64();
            instruments.call_retry_delay.record(delay, attributes);
        }
    }
}
