use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Status;
use grpc_compio::client::RetryStats;
use grpc_compio::server::SlotContext;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;

use crate::attributes;
use crate::client::{self, ClientSpan, Enabled};
use crate::server::{self, ServerSpan};

/// Records [gRFC A66]'s metrics for every call a server serves
/// ([`new`](Self::new), set with
/// [`Server::observer`](grpc_compio::server::Server::observer)) or a
/// channel makes ([`client`](Self::client), set with
/// [`Channel::observer`](grpc_compio::client::Channel::observer)).
///
/// # Server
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
///   names every method instead. A slot keeps up to 1024 distinct names;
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
/// | `grpc_compio.server.call.queued_cancelled` | counter | `{call}` |
///
/// A shed call, and one that failed past the memory budget, is a call like
/// any other in the A66 instruments, with `grpc.status`
/// `RESOURCE_EXHAUSTED`. A queued call the client cancelled never started,
/// so it is only in `queued` and `queued_cancelled`.
///
/// # Client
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
///   [`GrpcMethod`](grpc_compio::GrpcMethod)), and `other` for generic
///   calls, as A66 asks. [`record_all_methods`](Self::record_all_methods)
///   names every method instead. Up to 1024 distinct names, then `other`.
/// - `grpc.target` is the target given to [`client`](Self::client), in
///   A66's canonical form `scheme://[authority]/path`: a target without a
///   scheme gets `dns:///`.
/// - `grpc.status` is the code's name: the status the attempt or call
///   ended with, or `CANCELLED` when the caller dropped the call first.
/// - The sizes are each attempt's total of message bytes on the wire:
///   compressed when the call compresses, without the 5-byte prefixes,
///   metadata or HTTP/2 framing.
///
/// A call is one or more attempts. The first starts with the call, before the
/// channel's interceptors run and before the connection is picked; each ends
/// when its status is known. A stream the server refuses unprocessed is retried
/// transparently, as a new attempt that resends the request messages; retries
/// and hedged attempts under the service config's policy start attempts the
/// same way. The call's duration runs from its start until its status is
/// delivered. The observer sees every call made on the channel, also those an
/// interceptor or the channel fails before they are sent.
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
/// The attempt metrics but `started` take the optional labels asked for
/// ([`optional_labels`](Self::optional_labels)), as the attempt's pick set
/// them ([`Picked::with_label`](grpc_compio::client::__internal::Picked::with_label)),
/// or empty: gRFC A78's `grpc.lb.locality`, the locality xDS clusters name,
/// and gRFC A89's `grpc.lb.backend_service`.
///
/// # Building one
///
/// Build one per slot (it is `!Send`, as channels are), from the one
/// [`MeterProvider`] of the process: nanometer's metrics are process-wide
/// and export through the provider that made them first. The handles are
/// the slot's own, made on a series' first call; the histograms are
/// exported only through an SDK with `MetricProducer` (see the crate docs),
/// and the durations have nanometer's latency buckets, not A66's:
///
/// ```no_run
/// use grpc_compio::client::{Endpoint, Grpc};
/// use grpc_compio::server::Server;
/// use grpc_compio_otel::OtelObserver;
///
/// let provider = opentelemetry::global::meter_provider();
/// let server = Server::builder().observer(OtelObserver::new(&*provider));
///
/// let channel = Endpoint::from_static("http://[::1]:50051")
///     .connect_lazy()
///     .observer(OtelObserver::client(&*provider, "dns:///[::1]:50051"));
/// let client = Grpc::new(channel);
/// ```
///
/// [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
/// [gRFC A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md
/// [`Service::call_type`]: grpc_compio::server::Service::call_type
#[derive(Clone)]
pub struct OtelObserver {
    side: Side,
    all_methods: bool,
    enabled: Enabled,
}

#[derive(Clone)]
enum Side {
    Server(Rc<server::Instruments>),
    Client(Rc<client::Instruments>),
}

impl fmt::Debug for OtelObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtelObserver")
            .field("target", &self.target())
            .field("all_methods", &self.all_methods)
            .field("enabled", &self.enabled)
            .finish_non_exhaustive()
    }
}

impl OtelObserver {
    /// A server observer, recording into instruments of `provider`'s
    /// `grpc-compio` meter. Keep the provider alive for as long as you
    /// export: once the app's last `SdkMeterProvider` handle drops, the SDK
    /// shuts it down and its series (the counters) leave the exporter. Keep
    /// one in `main`, or clone it (cheaply) into the closures that build
    /// observers.
    pub fn new<P: MeterProvider + ?Sized>(provider: &P) -> Self {
        let meter = attributes::nano_meter(provider);
        OtelObserver {
            side: Side::Server(Rc::new(server::Instruments::new(meter, Vec::new()))),
            all_methods: false,
            enabled: Enabled::default(),
        }
    }

    /// A client observer, recording into instruments of `provider`'s
    /// `grpc-compio` meter, with `grpc.target` set to `target` (made
    /// canonical).
    pub fn client<P: MeterProvider + ?Sized>(provider: &P, target: impl Into<String>) -> Self {
        let meter = attributes::nano_meter(provider);
        OtelObserver {
            side: Side::Client(Rc::new(client::Instruments::new(meter, target.into()))),
            all_methods: false,
            enabled: Enabled::default(),
        }
    }

    /// Names every method in `grpc.method` instead of recording `other`:
    /// on a server, also methods it doesn't register; on a client, also
    /// generic calls'. Only where callers can't send arbitrary method
    /// names.
    pub fn record_all_methods(mut self, all: bool) -> Self {
        self.all_methods = all;
        self
    }

    /// Records `slot` on a server's call metrics (`grpc.server.call.started`
    /// and the duration and size histograms): its set's name as
    /// `grpc.slots` and its number as `grpc.slot`, for the observer of one
    /// slot of [`Slots`](grpc_compio::server::Slots): one series per slot
    /// (sum them in the query for one per method). Off by default. A client
    /// observer ignores it.
    pub fn slot<M>(mut self, slot: &SlotContext<M>) -> Self {
        if let Side::Server(instruments) = &self.side {
            let instruments = instruments.with_slot([
                KeyValue::new(attributes::SLOTS, slot.slots_name().to_owned()),
                KeyValue::new(attributes::SLOT, i64::from(slot.id().get())),
            ]);
            self.side = Side::Server(Rc::new(instruments));
        }
        self
    }

    /// Turns on the instruments named that are off by default: gRFC A96's
    /// `grpc.client.call.retries`, `grpc.client.call.transparent_retries`,
    /// `grpc.client.call.hedges` and `grpc.client.call.retry_delay`, which
    /// a client observer records. Other names (the instruments that are
    /// always on, or unknown ones) change nothing.
    ///
    /// ```
    /// use grpc_compio_otel::OtelObserver;
    ///
    /// let provider = opentelemetry::global::meter_provider();
    /// let observer = OtelObserver::client(&*provider, "dns:///[::1]:50051").enable_metrics([
    ///     "grpc.client.call.retries",
    ///     "grpc.client.call.transparent_retries",
    ///     "grpc.client.call.hedges",
    ///     "grpc.client.call.retry_delay",
    /// ]);
    /// ```
    pub fn enable_metrics<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Self {
        self.enabled.metrics(names);
        self
    }

    /// Records the optional labels named where they apply, on
    /// `grpc.client.attempt.duration` and the two attempt size histograms:
    /// gRFC A78's `grpc.lb.locality`, the locality each client attempt went
    /// to, and gRFC A89's `grpc.lb.backend_service`, as the attempt's pick
    /// set them (empty when it didn't); and gRFC A108's
    /// `grpc.client.call.custom`, the application's label of the call (a
    /// [`TelemetryLabel`](grpc_compio::client::TelemetryLabel) in the
    /// request's extensions, empty without one), on every client call,
    /// attempt and retry metric. Other names change nothing.
    pub fn optional_labels<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Self {
        self.enabled.labels(names);
        self
    }

    /// The `grpc.target` a client observer records; `None` on a server.
    pub fn target(&self) -> Option<&str> {
        match &self.side {
            Side::Server(_) => None,
            Side::Client(instruments) => Some(instruments.target()),
        }
    }
}

impl CallObserver for OtelObserver {
    type Span = OtelSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> OtelSpan {
        OtelSpan(match &self.side {
            Side::Server(instruments) => {
                SpanSide::Server(ServerSpan::start(instruments, call, self.all_methods))
            }
            Side::Client(instruments) => SpanSide::Client(ClientSpan::start(
                instruments,
                call,
                self.all_methods,
                self.enabled,
            )),
        })
    }

    fn on_overload(&self, event: OverloadEvent) {
        if let Side::Server(instruments) = &self.side {
            instruments.overload(event);
        }
    }
}

/// One call an [`OtelObserver`] follows.
#[derive(Debug)]
pub struct OtelSpan(SpanSide);

#[derive(Debug)]
enum SpanSide {
    Server(ServerSpan),
    Client(ClientSpan),
}

impl CallSpan for OtelSpan {
    fn on_message_received_bytes(&self, size: usize) {
        match &self.0 {
            SpanSide::Server(span) => span.received(size),
            SpanSide::Client(span) => span.received(size),
        }
    }

    fn on_message_sent_bytes(&self, size: usize) {
        match &self.0 {
            SpanSide::Server(span) => span.sent(size),
            SpanSide::Client(span) => span.sent(size),
        }
    }

    fn on_optional_label(&self, key: &str, value: &str) {
        if let SpanSide::Client(span) = &self.0 {
            span.optional_label(key, value);
        }
    }

    fn on_attempt_end(&self, status: &Status) {
        if let SpanSide::Client(span) = &self.0 {
            span.attempt_end(status);
        }
    }

    fn on_retry_stats(&self, stats: RetryStats) {
        if let SpanSide::Client(span) = &self.0 {
            span.retry_stats(stats);
        }
    }

    fn on_end(self, status: &Status, elapsed: Duration) {
        match self.0 {
            SpanSide::Server(span) => span.end(status, elapsed),
            SpanSide::Client(span) => span.end(status),
        }
    }
}
