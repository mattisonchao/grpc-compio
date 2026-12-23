//! A test service, a server to run it, and an in-memory metrics pipeline to
//! read what was recorded.

#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::CallType;
use grpc_compio::transport::Error;
use grpc_compio::{Response, Status, rt};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};

#[derive(Clone, PartialEq, prost::Message)]
pub struct Num {
    #[prost(int64, tag = "1")]
    pub value: i64,
}

pub fn num(value: i64) -> Num {
    Num { value }
}

pub type Codec = ProstCodec<Num, Num>;

/// `test.Svc`: one method of each kind, plus some that fail or never end.
pub struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    fn call_type(&self, method: &str) -> Option<CallType> {
        match method {
            "/test.Svc/Echo" | "/test.Svc/Fail" | "/test.Svc/Sleep" => Some(CallType::Unary),
            "/test.Svc/Sum" => Some(CallType::ClientStreaming),
            "/test.Svc/Count" | "/test.Svc/Forever" => Some(CallType::ServerStreaming),
            "/test.Svc/Double" => Some(CallType::BidiStreaming),
            _ => None,
        }
    }

    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default())
            .accept_compressed(grpc_compio::codec::CompressionEncoding::Gzip);
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::invalid_argument("bad value"))
                })
                .await
            }
            "/test.Svc/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let mut sum = 0;
                    while let Some(n) = s.message().await? {
                        sum += n.value;
                    }
                    Ok(Response::new(num(sum)))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let items: Vec<Result<Num, Status>> = (0..n).map(|i| Ok(num(i))).collect();
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                grpc.unary(call, |_req| async move {
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Svc/Forever" => {
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold(0, |i| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(num(i)), i + 1))
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[derive(Clone, Default)]
pub struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    pub fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    pub async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

pub struct Running {
    pub addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    pub async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

pub async fn start(server: Server) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server;
    let router = server.add_service(Svc);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        stop,
        serving,
    }
}

/// A meter provider whose metrics the test collects when it asks, without
/// a background thread (which a simulated test may not start).
pub struct Metrics {
    provider: SdkMeterProvider,
    reader: Reader,
    /// For the shared pipeline ([`Metrics::shared`]): the points recorded
    /// before this test, and the lock that runs this binary's tests on it
    /// one at a time.
    shared: Option<Baseline>,
}

/// Cumulative points by metric name and attributes.
type Baseline = HashMap<(String, Vec<(String, String)>), Point>;

/// A manual reader the test keeps a handle to.
#[derive(Debug, Clone)]
struct Reader(Arc<ManualReader>);

impl MetricReader for Reader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, rm: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(rm)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

/// One data point: its attributes, and its value (a counter) or its count
/// and sum (a histogram).
#[derive(Debug, Clone, PartialEq)]
pub struct Point {
    pub attributes: Vec<(String, String)>,
    pub value: u64,
    pub count: u64,
    pub sum: f64,
    /// A gauge's value is read as it is, never as a difference.
    gauge: bool,
}

impl Point {
    fn has(&self, wanted: &[(&str, &str)]) -> bool {
        wanted
            .iter()
            .all(|(k, v)| self.attributes.iter().any(|(ak, av)| ak == k && av == v))
    }
}

impl Metrics {
    /// A pipeline of its own, for `OtelMetrics`, whose instruments belong
    /// to the provider they are built from.
    pub fn new() -> Self {
        let (provider, reader) = pipeline();
        Metrics {
            provider,
            reader,
            shared: None,
        }
    }

    /// The pipeline every test of this binary shares, for the observers:
    /// nanometer's metrics are process-wide, and export through the first
    /// provider that made them. The tests on it run one at a time, and
    /// read counters and histograms as what changed since they started.
    pub fn shared() -> Self {
        static SHARED: OnceLock<(SdkMeterProvider, Reader)> = OnceLock::new();
        one_at_a_time::acquire();
        let (provider, reader) = SHARED.get_or_init(pipeline).clone();
        let mut metrics = Metrics {
            provider,
            reader,
            shared: None,
        };
        let baseline = all_points(&metrics.collect())
            .into_iter()
            .map(|(name, p)| ((name, p.attributes.clone()), p))
            .collect();
        metrics.shared = Some(baseline);
        metrics
    }

    /// The provider the observers and recorders under test are built from.
    pub fn provider(&self) -> &SdkMeterProvider {
        &self.provider
    }

    /// Everything recorded so far.
    pub fn collect(&self) -> ResourceMetrics {
        let mut collected = ResourceMetrics::default();
        self.reader.collect(&mut collected).unwrap();
        collected
    }

    /// Every point of the instrument `name`, as of now: on the shared
    /// pipeline, what changed since the test started.
    pub fn points(&self, name: &str) -> Vec<Point> {
        let points = points(&self.collect(), name);
        let Some(baseline) = &self.shared else {
            return points;
        };
        points
            .into_iter()
            .filter_map(|mut p| {
                if p.gauge {
                    return Some(p);
                }
                let Some(before) = baseline.get(&(name.to_owned(), p.attributes.clone())) else {
                    return Some(p);
                };
                p.value -= before.value;
                p.count -= before.count;
                p.sum -= before.sum;
                (p.value != 0 || p.count != 0).then_some(p)
            })
            .collect()
    }

    /// The unit of the instrument `name`.
    pub fn unit(&self, name: &str) -> String {
        let mut collected = ResourceMetrics::default();
        self.reader.collect(&mut collected).unwrap();
        collected
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|m| m.name() == name)
            .map(|m| m.unit().to_owned())
            .unwrap_or_else(|| panic!("no {name}"))
    }

    /// The points of `name` with every attribute of `wanted`.
    pub fn matching(&self, name: &str, wanted: &[(&str, &str)]) -> Vec<Point> {
        self.points(name)
            .into_iter()
            .filter(|p| p.has(wanted))
            .collect()
    }

    /// The value of the counter `name` with the attributes `wanted`.
    pub fn counter(&self, name: &str, wanted: &[(&str, &str)]) -> u64 {
        self.matching(name, wanted).iter().map(|p| p.value).sum()
    }

    /// The count and sum of the histogram `name` with the attributes
    /// `wanted`.
    pub fn histogram(&self, name: &str, wanted: &[(&str, &str)]) -> (u64, f64) {
        self.matching(name, wanted)
            .iter()
            .fold((0, 0.0), |(c, s), p| (c + p.count, s + p.sum))
    }

    /// Waits until the histogram `name` has `count` values with `wanted`.
    pub async fn settle(&self, name: &str, wanted: &[(&str, &str)], count: u64) -> (u64, f64) {
        for _ in 0..500 {
            let seen = self.histogram(name, wanted);
            if seen.0 >= count {
                return seen;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let seen = self.histogram(name, wanted);
        panic!(
            "{name} {wanted:?}: {seen:?}, wanted {count} values; all: {:?}",
            self.points(name)
        );
    }
}

impl Drop for Metrics {
    fn drop(&mut self) {
        if self.shared.is_none() {
            let _ = self.provider.shutdown();
        } else {
            one_at_a_time::release();
        }
    }
}

/// A provider and the manual reader it collects through; with the
/// patched SDK (tests/otel-histograms), nanometer's histograms too.
fn pipeline() -> (SdkMeterProvider, Reader) {
    let builder = ManualReader::builder();
    #[cfg(otel_histograms)]
    let builder = builder.with_producer(nanometer::Producer::new());
    let reader = Reader(Arc::new(builder.build()));
    let provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    (provider, reader)
}

/// Every point of every metric, with its metric's name.
fn all_points(metrics: &ResourceMetrics) -> Vec<(String, Point)> {
    let names: std::collections::BTreeSet<String> = metrics
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .map(|m| m.name().to_owned())
        .collect();
    names
        .into_iter()
        .flat_map(|name| {
            points(metrics, &name)
                .into_iter()
                .map(move |p| (name.clone(), p))
        })
        .collect()
}

fn points(metrics: &ResourceMetrics, name: &str) -> Vec<Point> {
    let mut out = Vec::new();
    for scope in metrics.scope_metrics() {
        for metric in scope.metrics().filter(|m| m.name() == name) {
            let attrs = |it: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
                let mut v: Vec<_> = it
                    .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                    .collect();
                v.sort();
                v
            };
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                    for p in sum.data_points() {
                        out.push(Point {
                            attributes: attrs(&mut p.attributes()),
                            value: p.value(),
                            count: 0,
                            sum: 0.0,
                            gauge: false,
                        });
                    }
                }
                AggregatedMetrics::U64(MetricData::Histogram(hist)) => {
                    for p in hist.data_points() {
                        out.push(Point {
                            attributes: attrs(&mut p.attributes()),
                            value: 0,
                            count: p.count(),
                            sum: p.sum() as f64,
                            gauge: false,
                        });
                    }
                }
                AggregatedMetrics::F64(MetricData::Histogram(hist)) => {
                    for p in hist.data_points() {
                        out.push(Point {
                            attributes: attrs(&mut p.attributes()),
                            value: 0,
                            count: p.count(),
                            sum: p.sum(),
                            gauge: false,
                        });
                    }
                }
                AggregatedMetrics::I64(MetricData::Sum(sum)) => {
                    for p in sum.data_points() {
                        out.push(Point {
                            attributes: attrs(&mut p.attributes()),
                            value: u64::try_from(p.value()).expect("a non-negative sum"),
                            count: 0,
                            sum: 0.0,
                            gauge: false,
                        });
                    }
                }
                AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
                    for p in gauge.data_points() {
                        out.push(Point {
                            attributes: attrs(&mut p.attributes()),
                            value: p.value(),
                            count: 0,
                            sum: 0.0,
                            gauge: true,
                        });
                    }
                }
                AggregatedMetrics::I64(MetricData::Gauge(gauge)) => {
                    for p in gauge.data_points() {
                        out.push(Point {
                            attributes: attrs(&mut p.attributes()),
                            value: u64::try_from(p.value()).expect("a gauge of counts"),
                            count: 0,
                            sum: 0.0,
                            gauge: true,
                        });
                    }
                }
                other => panic!("{name}: unexpected data {other:?}"),
            }
        }
    }
    out
}

/// A server that refuses each connection's first stream (REFUSED_STREAM),
/// which the client retries transparently, and answers the others with
/// their request messages and `OK`.
pub async fn refuse_first() -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                let mut first = true;
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    if std::mem::take(&mut first) {
                        respond.send_reset(h2::Reason::REFUSED_STREAM);
                        continue;
                    }
                    rt::spawn(async move {
                        let mut body = request.into_body();
                        let mut data = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            data.extend_from_slice(&chunk);
                        }
                        let response = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let mut send = respond.send_response(response, false).unwrap();
                        let _ = send.send_data(bytes::Bytes::from(data), false);
                        let mut trailers = http::HeaderMap::new();
                        trailers.insert("grpc-status", "0".parse().unwrap());
                        let _ = send.send_trailers(trailers);
                    })
                    .detach();
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// The lock that runs the tests on the shared pipeline one at a time. A
/// test holds it from `Metrics::shared` until its `Metrics` drops, or until
/// its thread ends: a test that panics inside `rt::test` may never drop its
/// future, and the next test must not wait for it forever.
mod one_at_a_time {
    use std::cell::Cell;
    // Tests are threads of one process; this is test code, not the call path.
    #[allow(clippy::disallowed_types)]
    use std::sync::{Condvar, Mutex};

    #[allow(clippy::disallowed_types)]
    static BUSY: Mutex<bool> = Mutex::new(false);
    static FREE: Condvar = Condvar::new();

    /// Whether this thread holds the lock; releases it when the thread ends.
    struct Held(Cell<bool>);

    impl Drop for Held {
        fn drop(&mut self) {
            if self.0.get() {
                unlock();
            }
        }
    }

    thread_local! {
        static HELD: Held = const { Held(Cell::new(false)) };
    }

    pub fn acquire() {
        assert!(
            !HELD.with(|held| held.0.get()),
            "Metrics::shared twice in one test: drop the first one before"
        );
        let mut busy = BUSY
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while *busy {
            busy = FREE
                .wait(busy)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        *busy = true;
        HELD.with(|held| held.0.set(true));
    }

    pub fn release() {
        if HELD.with(|held| held.0.replace(false)) {
            unlock();
        }
    }

    fn unlock() {
        *BUSY
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = false;
        FREE.notify_one();
    }
}
