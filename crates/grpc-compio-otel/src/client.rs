//! Client metrics: a channel wrapper recording A66's `grpc.client.*`
//! instruments, and A96's retry instruments when asked.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::client::{CallEvent, ClientStream, GrpcService, RetryStats};
use grpc_compio::{GrpcMethod, Request, Status, rt};
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::{KeyValue, StringValue};

use crate::attributes::{self, Methods};

/// A channel (or any [`GrpcService`]) recording [gRFC A66]'s client
/// metrics for every call made on it:
///
/// | Instrument | Kind | Unit | Attributes |
/// |---|---|---|---|
/// | `grpc.client.attempt.started` | counter | `{attempt}` | `grpc.method`, `grpc.target` |
/// | `grpc.client.attempt.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |
/// | `grpc.client.attempt.sent_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.target`, `grpc.status` |
/// | `grpc.client.attempt.rcvd_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.target`, `grpc.status` |
/// | `grpc.client.call.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |
///
/// - `grpc.method` is the full method name without the leading `/` for
///   calls a generated client makes (they name their method with
///   [`GrpcMethod`]), and `other` for generic calls, as A66 asks.
///   [`record_all_methods`](Self::record_all_methods) names every method
///   instead. Up to 1024 distinct names, then `other`.
/// - `grpc.target` is the target given to [`new`](Self::new), in A66's
///   canonical form `scheme://[authority]/path`: a target without a scheme
///   gets `dns:///`.
/// - `grpc.status` is the code's name: the status the attempt or call
///   ended with, or `CANCELLED` when the caller dropped the call first.
/// - The sizes are each attempt's total of message bytes on the wire:
///   compressed when the call compresses, without the 5-byte prefixes,
///   metadata or HTTP/2 framing.
///
/// A call is one or more attempts. The first starts with the call, before
/// the connection is picked; each ends when its status is known. A stream
/// the server refuses unprocessed is retried transparently, as a new
/// attempt that resends the request messages (see
/// [`CallEvent::AttemptEnded`]); retries and hedged attempts under the
/// service config's policy start attempts the same way.
/// The call's duration runs from its start until its status is delivered.
///
/// [gRFC A96]'s per-call retry instruments (gRFC A45 in OpenTelemetry form)
/// are experimental there, so they are off until
/// [`enable_metrics`](Self::enable_metrics) names them:
///
/// | Instrument | Kind | Unit | Attributes |
/// |---|---|---|---|
/// | `grpc.client.call.retries` | histogram | `{retry}` | `grpc.method`, `grpc.target` |
/// | `grpc.client.call.transparent_retries` | histogram | `{transparent_retry}` | `grpc.method`, `grpc.target` |
/// | `grpc.client.call.hedges` | histogram | `{hedge}` | `grpc.method`, `grpc.target` |
/// | `grpc.client.call.retry_delay` | histogram | `s` | `grpc.method`, `grpc.target` |
///
/// Each records once per call, as the call ends: the attempts the retry
/// policy made after the first, the transparent retries of streams the
/// server refused unprocessed, the attempts the hedging policy made after
/// the first, and the total time the call had no attempt in flight (see
/// [`RetryStats`]). As A96 says, the three counts are not recorded when
/// they are zero; the delay is recorded for every call, zero included.
///
/// The attempt metrics but `started` take gRFC A78's optional
/// `grpc.lb.locality` label when asked for
/// ([`optional_labels`](Self::optional_labels)): the locality the attempt's
/// pick named ([`CallEvent::Locality`]), which xDS clusters do, or empty.
///
/// Calls stopped by something outside this wrapper are counted here only
/// if this wrapper sees them: wrap an
/// [`InterceptedService`](grpc_compio::service::InterceptedService) to
/// count the calls its interceptor rejects, or be wrapped by it to count
/// only the calls sent.
///
/// Build one per core (it is `!Send`, as channels are), from a [`Meter`]
/// shared by all cores:
///
/// ```no_run
/// use grpc_compio::client::{Endpoint, Grpc};
/// use grpc_compio_otel::OtelChannel;
///
/// let meter = opentelemetry::global::meter("grpc-compio");
/// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
/// let client = Grpc::new(OtelChannel::new(channel, &meter, "dns:///[::1]:50051"));
/// ```
///
/// [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
/// [gRFC A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md
pub struct OtelChannel<S> {
    inner: S,
    instruments: Rc<Instruments>,
    all_methods: bool,
    enabled: Enabled,
}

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
struct Enabled {
    retries: bool,
    transparent_retries: bool,
    hedges: bool,
    retry_delay: bool,
    /// The optional `grpc.lb.locality` label (gRFC A78).
    locality: bool,
}

impl Enabled {
    fn any_retry(self) -> bool {
        self.retries || self.transparent_retries || self.hedges || self.retry_delay
    }
}

struct Instruments {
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

impl<S> OtelChannel<S> {
    /// Wraps `inner`, recording into instruments of `meter` with
    /// `grpc.target` set to `target` (made canonical).
    pub fn new(inner: S, meter: &Meter, target: impl Into<String>) -> Self {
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
        OtelChannel {
            inner,
            instruments: Rc::new(Instruments {
                target: StringValue::from(attributes::canonical_target(target.into())),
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
            }),
            all_methods: false,
            enabled: Enabled::default(),
        }
    }

    /// Turns on the instruments named that are off by default: gRFC A96's
    /// `grpc.client.call.retries`, `grpc.client.call.transparent_retries`,
    /// `grpc.client.call.hedges` and `grpc.client.call.retry_delay`. Other
    /// names (the instruments that are always on, or unknown ones) change
    /// nothing.
    ///
    /// ```no_run
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio_otel::OtelChannel;
    ///
    /// let meter = opentelemetry::global::meter("grpc-compio");
    /// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
    /// let channel = OtelChannel::new(channel, &meter, "dns:///[::1]:50051").enable_metrics([
    ///     "grpc.client.call.retries",
    ///     "grpc.client.call.transparent_retries",
    ///     "grpc.client.call.hedges",
    ///     "grpc.client.call.retry_delay",
    /// ]);
    /// ```
    pub fn enable_metrics<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Self {
        for name in names {
            match name {
                RETRIES => self.enabled.retries = true,
                TRANSPARENT_RETRIES => self.enabled.transparent_retries = true,
                HEDGES => self.enabled.hedges = true,
                RETRY_DELAY => self.enabled.retry_delay = true,
                _ => {}
            }
        }
        self
    }

    /// Names every method in `grpc.method`, also generic calls', instead of
    /// recording those as `other`.
    pub fn record_all_methods(mut self, all: bool) -> Self {
        self.all_methods = all;
        self
    }

    /// Records the optional labels named where they apply: gRFC A78's
    /// `grpc.lb.locality`, the locality each attempt went to (as xDS picks
    /// name it; empty when none did), on `grpc.client.attempt.duration`
    /// and the two attempt size histograms. Other names change nothing.
    pub fn optional_labels<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Self {
        for name in names {
            if name == attributes::LOCALITY {
                self.enabled.locality = true;
            }
        }
        self
    }

    /// The wrapped channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The `grpc.target` recorded.
    pub fn target(&self) -> &str {
        self.instruments.target.as_str()
    }
}

impl<S: Clone> Clone for OtelChannel<S> {
    fn clone(&self) -> Self {
        OtelChannel {
            inner: self.inner.clone(),
            instruments: self.instruments.clone(),
            all_methods: self.all_methods,
            enabled: self.enabled,
        }
    }
}

impl<S: fmt::Debug> fmt::Debug for OtelChannel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtelChannel")
            .field("inner", &self.inner)
            .field("target", &self.target())
            .finish_non_exhaustive()
    }
}

/// One attempt of a call, while it runs.
#[derive(Clone, Copy)]
struct Attempt {
    start: Instant,
    sent: u64,
    rcvd: u64,
}

/// One call, from its start until its status is delivered.
struct CallRecorder {
    instruments: Rc<Instruments>,
    method: KeyValue,
    start: Instant,
    attempt: Cell<Attempt>,
    enabled: Enabled,
    /// What the call's attempts came to, once it ends.
    retry_stats: Cell<RetryStats>,
    /// The locality of the attempt running now, if its pick named one.
    locality: RefCell<Option<StringValue>>,
    /// The call's end has been recorded.
    ended: Cell<bool>,
}

impl CallRecorder {
    fn start(instruments: Rc<Instruments>, method: KeyValue, enabled: Enabled) -> Rc<Self> {
        let start = rt::now();
        let call = Rc::new(CallRecorder {
            instruments,
            method,
            start,
            attempt: Cell::new(Attempt {
                start,
                sent: 0,
                rcvd: 0,
            }),
            enabled,
            retry_stats: Cell::default(),
            locality: RefCell::new(None),
            ended: Cell::new(false),
        });
        call.count_attempt();
        call
    }

    fn target(&self) -> KeyValue {
        KeyValue::new(attributes::TARGET, self.instruments.target.clone())
    }

    fn count_attempt(&self) {
        let attributes = [self.method.clone(), self.target()];
        self.instruments.attempt_started.add(1, &attributes);
    }

    fn on_event(&self, event: &CallEvent<'_>) {
        let mut attempt = self.attempt.get();
        match event {
            CallEvent::MessageSent { size } => attempt.sent += *size as u64,
            CallEvent::MessageReceived { size } => attempt.rcvd += *size as u64,
            CallEvent::Locality { locality } if self.enabled.locality => {
                *self.locality.borrow_mut() = Some(StringValue::from((*locality).to_owned()));
            }
            CallEvent::AttemptEnded { status, .. } => {
                let now = self.end_attempt(status);
                self.locality.borrow_mut().take();
                self.count_attempt();
                attempt = Attempt {
                    start: now,
                    sent: 0,
                    rcvd: 0,
                };
            }
            CallEvent::CallEnded { retry_stats } => self.retry_stats.set(*retry_stats),
            _ => {}
        }
        self.attempt.set(attempt);
    }

    /// Records the attempt running now as ended with `status`; returns when.
    fn end_attempt(&self, status: &Status) -> Instant {
        let now = rt::now();
        let attempt = self.attempt.get();
        let locality = self.locality.borrow().clone();
        let all = [
            self.method.clone(),
            self.target(),
            attributes::status(status.code()),
            KeyValue::new(
                attributes::LOCALITY,
                locality.unwrap_or_else(|| StringValue::from("")),
            ),
        ];
        // The locality only when asked for.
        let attributes = if self.enabled.locality {
            &all[..]
        } else {
            &all[..3]
        };
        let instruments = &self.instruments;
        let elapsed = now.saturating_duration_since(attempt.start).as_secs_f64();
        instruments.attempt_duration.record(elapsed, attributes);
        instruments.attempt_sent.record(attempt.sent, attributes);
        instruments.attempt_rcvd.record(attempt.rcvd, attributes);
        now
    }

    /// Records the last attempt and the call as ended with `status`, once.
    fn end(&self, status: &Status) {
        if self.ended.replace(true) {
            return;
        }
        let now = self.end_attempt(status);
        let attributes = [
            self.method.clone(),
            self.target(),
            attributes::status(status.code()),
        ];
        let elapsed = now.saturating_duration_since(self.start).as_secs_f64();
        self.instruments.call_duration.record(elapsed, &attributes);
        if self.enabled.any_retry() {
            self.record_retries();
        }
    }

    /// Records what the call's attempts came to (gRFC A96): each count
    /// only when it isn't zero, the delay always.
    fn record_retries(&self) {
        let stats = self.retry_stats.get();
        let attributes = [self.method.clone(), self.target()];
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
                histogram.record(u64::from(count), &attributes);
            }
        }
        if enabled.retry_delay {
            let delay = stats.retry_delay.as_secs_f64();
            instruments.call_retry_delay.record(delay, &attributes);
        }
    }
}

/// A call dropped while it was still opening (picking, connecting, waiting
/// for ready, or in a slower layer) ended CANCELLED.
impl Drop for CallRecorder {
    fn drop(&mut self) {
        self.end(&Status::cancelled("the call was dropped"));
    }
}

impl<S: GrpcService> GrpcService for OtelChannel<S> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let instruments = &self.instruments;
        let registered = request.extensions().get::<GrpcMethod<'static>>().is_some();
        let method = if self.all_methods || registered {
            instruments.methods.get(path)
        } else {
            attributes::other_method()
        };
        let call = CallRecorder::start(instruments.clone(), method, self.enabled);
        match self.inner.call(path, request, max_response_size).await {
            Ok(stream) => {
                let events = call.clone();
                stream.on_event(move |event| events.on_event(event));
                stream.on_end(move |status| call.end(status));
                Ok(stream)
            }
            Err(status) => {
                call.end(&status);
                Err(status)
            }
        }
    }
}
