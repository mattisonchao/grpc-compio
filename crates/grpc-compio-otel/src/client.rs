//! Client metrics: the client side of [`OtelObserver`](crate::OtelObserver),
//! recording A66's `grpc.client.*` instruments, and A96's retry instruments
//! when asked.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::client::RetryStats;
use grpc_compio::service::CallInfo;
use grpc_compio::{Code, Status, rt};
use nanometer::{CounterDef, HistogramDef, LatencyDef, LocalCounter, LocalHistogram, LocalLatency};
use opentelemetry::{KeyValue, StringValue};

use crate::attributes::{self, RETRY_BUCKETS, SIZE_BUCKETS, TRANSPARENT_RETRY_BUCKETS};
use crate::series::{self, Cache, Interner};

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

const ATTEMPT_STARTED: CounterDef = CounterDef::new("grpc.client.attempt.started")
    .unit("{attempt}")
    .description(
        "The total number of RPC attempts started, including those that have not completed.",
    );
const ATTEMPT_DURATION: LatencyDef = LatencyDef::new("grpc.client.attempt.duration").description(
    "End-to-end time taken to complete an RPC attempt, including picking a connection.",
);
const ATTEMPT_SENT: HistogramDef = HistogramDef::new(
    "grpc.client.attempt.sent_total_compressed_message_size",
)
.unit("By")
.description(
    "Compressed request message bytes sent per RPC attempt, without gRPC or transport framing.",
)
.buckets(SIZE_BUCKETS);
const ATTEMPT_RCVD: HistogramDef =
    HistogramDef::new("grpc.client.attempt.rcvd_total_compressed_message_size")
        .unit("By")
        .description(
            "Compressed response message bytes received per RPC attempt, without gRPC or transport framing.",
        )
        .buckets(SIZE_BUCKETS);
const CALL_DURATION: LatencyDef = LatencyDef::new("grpc.client.call.duration").description(
    "End-to-end time the gRPC library takes to complete an RPC, from the application's perspective.",
);
const CALL_RETRIES: HistogramDef = HistogramDef::new(RETRIES)
    .unit("{retry}")
    .description(
        "Number of retries during the client call. If there were no retries, 0 is not reported.",
    )
    .buckets(RETRY_BUCKETS);
const CALL_TRANSPARENT_RETRIES: HistogramDef = HistogramDef::new(TRANSPARENT_RETRIES)
    .unit("{transparent_retry}")
    .description(
        "Number of transparent retries during the client call. If there were no transparent retries, 0 is not reported.",
    )
    .buckets(TRANSPARENT_RETRY_BUCKETS);
const CALL_HEDGES: HistogramDef = HistogramDef::new(HEDGES)
    .unit("{hedge}")
    .description(
        "Number of hedges during the client call. If there were no hedges, 0 is not reported.",
    )
    .buckets(RETRY_BUCKETS);
const CALL_RETRY_DELAY: LatencyDef = LatencyDef::new(RETRY_DELAY)
    .description("Total time of delay while there is no active attempt during the client call.");

/// A label id that the series doesn't carry (its label isn't enabled).
const ABSENT: u32 = u32::MAX;

/// The optional label values of the attempt running now, as its pick set
/// them.
#[derive(Clone, Copy, Debug, Default)]
enum Label {
    /// Not set: recorded empty.
    #[default]
    Unset,
    Id(u32),
    /// Past its interner's bound: the attempt goes to the overflow series.
    Full,
}

/// What an attempt records as it ends, for one series.
struct AttemptEnded {
    duration: LocalLatency,
    sent: LocalHistogram,
    rcvd: LocalHistogram,
}

/// Method, custom label.
type CallKey = (u32, u32);
/// Method, status, the attempt labels, custom label.
type AttemptKey = (u32, Code, [u32; 2], u32);

/// One client observer's handles: one slot's.
pub(crate) struct Instruments {
    meter: nanometer::Meter,
    target: StringValue,
    methods: Interner,
    /// The values of [`attributes::ATTEMPT_LABELS`], one interner each.
    labels: [Interner; 2],
    custom: Interner,
    attempt_started: Cache<CallKey, LocalCounter>,
    attempt_ended: Cache<AttemptKey, AttemptEnded>,
    call_duration: Cache<(u32, Code, u32), LocalLatency>,
    retries: Cache<CallKey, LocalHistogram>,
    transparent_retries: Cache<CallKey, LocalHistogram>,
    hedges: Cache<CallKey, LocalHistogram>,
    retry_delay: Cache<CallKey, LocalLatency>,
}

impl fmt::Debug for Instruments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Instruments")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

impl Instruments {
    /// The client handles of `meter`, with `grpc.target` set to `target`
    /// (made canonical).
    pub(crate) fn new(meter: nanometer::Meter, target: String) -> Self {
        Instruments {
            meter,
            target: StringValue::from(attributes::canonical_target(target)),
            methods: Interner::default(),
            labels: Default::default(),
            custom: Interner::default(),
            attempt_started: Cache::default(),
            attempt_ended: Cache::default(),
            call_duration: Cache::default(),
            retries: Cache::default(),
            transparent_retries: Cache::default(),
            hedges: Cache::default(),
            retry_delay: Cache::default(),
        }
    }

    /// The `grpc.target` recorded.
    pub(crate) fn target(&self) -> &str {
        self.target.as_str()
    }

    /// The attributes of a series: method and target, the status and the
    /// attempt labels when given, and the custom label unless [`ABSENT`].
    /// `None` (a series past this observer's bound) is the overflow series,
    /// and so is one past the process's bound for `metric` ([`series::admit`]).
    fn attributes(
        &self,
        metric: &'static str,
        series: Option<(u32, Option<Code>, [u32; 2], u32)>,
    ) -> Vec<KeyValue> {
        let Some((method, status, labels, custom)) = series else {
            return series::overflow().into();
        };
        let mut attributes = vec![
            self.methods.method(method),
            KeyValue::new(attributes::TARGET, self.target.clone()),
        ];
        attributes.extend(status.map(attributes::status));
        for (i, id) in labels.into_iter().enumerate() {
            if id != ABSENT {
                attributes.push(KeyValue::new(
                    attributes::ATTEMPT_LABELS[i],
                    self.labels[i].value(id),
                ));
            }
        }
        if custom != ABSENT {
            attributes.push(KeyValue::new(attributes::CUSTOM, self.custom.value(custom)));
        }
        series::admit(metric, attributes).unwrap_or_else(|| series::overflow().into())
    }

    /// The attributes of a per-call series without a status.
    fn per_call(&self, metric: &'static str, key: Option<&CallKey>) -> Vec<KeyValue> {
        self.attributes(metric, key.map(|&(m, c)| (m, None, [ABSENT; 2], c)))
    }
}

/// One attempt of a call, while it runs.
#[derive(Clone, Copy, Debug)]
struct Attempt {
    start: Instant,
    sent: u64,
    rcvd: u64,
    labels: [Label; 2],
}

/// One client call, from its start until its status is delivered.
#[derive(Debug)]
pub(crate) struct ClientSpan {
    instruments: Rc<Instruments>,
    method: u32,
    /// The custom label's id, [`ABSENT`] when not enabled, `None` past its
    /// interner's bound.
    custom: Option<u32>,
    /// When the call started: the first attempt's start too.
    start: Instant,
    attempt: Cell<Attempt>,
    enabled: Enabled,
    /// What the call's attempts came to, once it ends.
    retry_stats: Cell<RetryStats>,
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
            instruments.methods.method_id(call.path())
        } else {
            series::OTHER_METHOD
        };
        let custom = if enabled.custom {
            instruments
                .custom
                .id(call.telemetry_label().unwrap_or_default())
        } else {
            Some(ABSENT)
        };
        let start = rt::now();
        let span = ClientSpan {
            instruments: instruments.clone(),
            method,
            custom,
            start,
            attempt: Cell::new(Attempt {
                start,
                sent: 0,
                rcvd: 0,
                labels: Default::default(),
            }),
            enabled,
            retry_stats: Cell::default(),
        };
        span.count_attempt();
        span
    }

    /// The key of the per-call series, `None` when it overflows.
    fn call_key(&self) -> Option<CallKey> {
        self.custom.map(|custom| (self.method, custom))
    }

    fn count_attempt(&self) {
        let i = &self.instruments;
        i.attempt_started.with(
            self.call_key(),
            |key| {
                i.meter.counter(
                    ATTEMPT_STARTED,
                    &i.per_call("grpc.client.attempt.started", key),
                )
            },
            |started| started.add(1),
        );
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
        if let Some(i) = attributes::attempt_label(key)
            && self.enabled.labels[i]
        {
            let mut attempt = self.attempt.get();
            attempt.labels[i] = self.instruments.labels[i]
                .id(value)
                .map_or(Label::Full, Label::Id);
            self.attempt.set(attempt);
        }
    }

    /// An attempt ended with `status` and another one starts.
    pub(crate) fn attempt_end(&self, status: &Status) {
        let now = self.end_attempt(status);
        self.count_attempt();
        self.attempt.set(Attempt {
            start: now,
            sent: 0,
            rcvd: 0,
            labels: Default::default(),
        });
    }

    pub(crate) fn retry_stats(&self, stats: RetryStats) {
        self.retry_stats.set(stats);
    }

    /// The attempt labels' ids for its series: [`ABSENT`] where not
    /// enabled, empty where the pick set none; `None` past a bound.
    fn attempt_labels(&self, attempt: &Attempt) -> Option<[u32; 2]> {
        let mut ids = [ABSENT; 2];
        for (i, id) in ids.iter_mut().enumerate() {
            if !self.enabled.labels[i] {
                continue;
            }
            *id = match attempt.labels[i] {
                Label::Id(id) => id,
                Label::Unset => self.instruments.labels[i].id("")?,
                Label::Full => return None,
            };
        }
        Some(ids)
    }

    /// Records the attempt running now as ended with `status`; returns when.
    fn end_attempt(&self, status: &Status) -> Instant {
        let now = rt::now();
        let attempt = self.attempt.get();
        let code = status.code();
        let key = self
            .custom
            .zip(self.attempt_labels(&attempt))
            .map(|(custom, labels)| (self.method, code, labels, custom));
        let i = &self.instruments;
        i.attempt_ended.with(
            key,
            |key| {
                let attributes = i.attributes(
                    "grpc.client.attempt.duration",
                    key.map(|&(m, c, l, u)| (m, Some(c), l, u)),
                );
                AttemptEnded {
                    duration: i.meter.latency(ATTEMPT_DURATION, &attributes),
                    sent: i.meter.histogram(ATTEMPT_SENT, &attributes),
                    rcvd: i.meter.histogram(ATTEMPT_RCVD, &attributes),
                }
            },
            |ended| {
                ended
                    .duration
                    .record(now.saturating_duration_since(attempt.start));
                ended.sent.record(attempt.sent);
                ended.rcvd.record(attempt.rcvd);
            },
        );
        now
    }

    /// Records the last attempt and the call as ended with `status`. The
    /// call's duration is measured from the span's own start, so a call of
    /// one attempt has the attempt's duration.
    pub(crate) fn end(self, status: &Status) {
        let now = self.end_attempt(status);
        let code = status.code();
        let i = &self.instruments;
        i.call_duration.with(
            self.custom.map(|custom| (self.method, code, custom)),
            |key| {
                let series = key.map(|&(m, c, u)| (m, Some(c), [ABSENT; 2], u));
                i.meter.latency(
                    CALL_DURATION,
                    &i.attributes("grpc.client.call.duration", series),
                )
            },
            |duration| duration.record(now.saturating_duration_since(self.start)),
        );
        if self.enabled.any_retry() {
            self.record_retries();
        }
    }

    /// Records what the call's attempts came to (gRFC A96): each count
    /// only when it isn't zero, the delay always.
    fn record_retries(&self) {
        let stats = self.retry_stats.get();
        let i = &self.instruments;
        let enabled = self.enabled;
        let counts = [
            (
                enabled.retries,
                stats.retries,
                &i.retries,
                CALL_RETRIES,
                RETRIES,
            ),
            (
                enabled.transparent_retries,
                stats.transparent_retries,
                &i.transparent_retries,
                CALL_TRANSPARENT_RETRIES,
                TRANSPARENT_RETRIES,
            ),
            (enabled.hedges, stats.hedges, &i.hedges, CALL_HEDGES, HEDGES),
        ];
        for (on, count, cache, def, name) in counts {
            if on && count > 0 {
                cache.with(
                    self.call_key(),
                    |key| i.meter.histogram(def, &i.per_call(name, key)),
                    |histogram| histogram.record(u64::from(count)),
                );
            }
        }
        if enabled.retry_delay {
            i.retry_delay.with(
                self.call_key(),
                |key| {
                    i.meter
                        .latency(CALL_RETRY_DELAY, &i.per_call(RETRY_DELAY, key))
                },
                |delay| delay.record(stats.retry_delay),
            );
        }
    }
}
