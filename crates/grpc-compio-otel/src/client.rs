//! Client metrics: a channel wrapper recording A66's `grpc.client.*`
//! instruments.

use std::fmt;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::client::{ClientStream, GrpcService};
use grpc_compio::{Request, Status, rt};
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
/// | `grpc.client.call.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |
///
/// `grpc.method` is the full method name without the leading `/`, as on
/// the server (up to 1024 distinct names, then `other`). `grpc.target` is
/// the target given to [`new`](Self::new), as the channel's URI.
/// `grpc.status` is the code's name: the status the call ended with, or
/// `CANCELLED` when the caller dropped it before it ended.
///
/// A call is timed from when it is opened until its status is known: its
/// trailers arrive, its deadline passes, it fails, or it is dropped.
/// grpc-compio makes one attempt per call (no retries), so each call
/// records one attempt with the same duration.
///
/// Calls stopped by something outside this wrapper are counted here only
/// if this wrapper sees them: wrap an
/// [`InterceptedService`](grpc_compio::service::InterceptedService) to
/// count the calls its interceptor rejects, or be wrapped by it to count
/// only the calls sent. A response message that fails to decode after the
/// call ended with `OK` is recorded as `OK`.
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
pub struct OtelChannel<S> {
    inner: S,
    instruments: Rc<Instruments>,
}

struct Instruments {
    target: StringValue,
    attempt_started: Counter<u64>,
    attempt_duration: Histogram<f64>,
    call_duration: Histogram<f64>,
    methods: Methods,
}

impl<S> OtelChannel<S> {
    /// Wraps `inner`, recording into instruments of `meter` with
    /// `grpc.target` set to `target`.
    pub fn new(inner: S, meter: &Meter, target: impl Into<String>) -> Self {
        let duration = |name, description| {
            meter
                .f64_histogram(name)
                .with_description(description)
                .with_unit("s")
                .with_boundaries(attributes::latency_buckets())
                .build()
        };
        OtelChannel {
            inner,
            instruments: Rc::new(Instruments {
                target: StringValue::from(target.into()),
                attempt_started: meter
                    .u64_counter("grpc.client.attempt.started")
                    .with_description("Call attempts this client has opened.")
                    .with_unit("{attempt}")
                    .build(),
                attempt_duration: duration(
                    "grpc.client.attempt.duration",
                    "How long each attempt took, from being opened until its status was known.",
                ),
                call_duration: duration(
                    "grpc.client.call.duration",
                    "How long each call took, as the caller saw it.",
                ),
                methods: Methods::default(),
            }),
        }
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

impl Instruments {
    fn end(&self, method: KeyValue, start: Instant, status: &Status) {
        let elapsed = rt::now().saturating_duration_since(start).as_secs_f64();
        let attributes = [
            method,
            KeyValue::new(attributes::TARGET, self.target.clone()),
            attributes::status(status.code()),
        ];
        self.attempt_duration.record(elapsed, &attributes);
        self.call_duration.record(elapsed, &attributes);
    }
}

impl<S: Clone> Clone for OtelChannel<S> {
    fn clone(&self) -> Self {
        OtelChannel {
            inner: self.inner.clone(),
            instruments: self.instruments.clone(),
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

impl<S: GrpcService> GrpcService for OtelChannel<S> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let instruments = &self.instruments;
        let method = instruments.methods.get(path);
        let start = rt::now();
        instruments.attempt_started.add(
            1,
            &[
                method.clone(),
                KeyValue::new(attributes::TARGET, instruments.target.clone()),
            ],
        );
        match self.inner.call(path, request, max_response_size).await {
            Ok(stream) => {
                let instruments = instruments.clone();
                stream.on_end(move |status| instruments.end(method, start, status));
                Ok(stream)
            }
            Err(status) => {
                instruments.end(method, start, &status);
                Err(status)
            }
        }
    }
}
