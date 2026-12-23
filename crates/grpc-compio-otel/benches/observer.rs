//! What a server observer costs on a small unary call: calls per second
//! with no observer, with one recording into the OpenTelemetry SDK's
//! instruments directly (as grpc-compio-otel did before 0.12), and with
//! `OtelObserver` (nanometer handles per slot), on 1 slot and on many.
//!
//! `cargo bench -p grpc-compio-otel --bench observer` (release build). Each
//! slot gets one client thread with 8 calls in flight over its own
//! connection, for `BENCH_SECONDS` (default 3) per case.

// Benchmarks measure the real world: OS threads and the wall clock.
#![allow(clippy::disallowed_methods, missing_docs)]

use std::cell::Cell;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, Slots};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, CallType};
use grpc_compio::{GrpcMethod, Request, Response, Status, rt};
use grpc_compio_otel::OtelObserver;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, MeterProvider};
use opentelemetry_sdk::metrics::{ManualReader, SdkMeterProvider};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "bench.Echo";
}

impl Service for Echo {
    fn call_type(&self, method: &str) -> Option<CallType> {
        (method == "/bench.Echo/Echo").then_some(CallType::Unary)
    }

    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Num, Num>::default())
            .unary(call, |req: Request<Num>| async move {
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

/// The server observer of 0.11: the SDK's instruments, with the method and
/// status as attributes on each call.
#[derive(Clone)]
struct SdkObserver {
    started: Counter<u64>,
    duration: Histogram<f64>,
    sent: Histogram<u64>,
    rcvd: Histogram<u64>,
}

struct SdkSpan {
    observer: SdkObserver,
    method: KeyValue,
    sent: Cell<u64>,
    rcvd: Cell<u64>,
}

impl SdkObserver {
    fn new(provider: &SdkMeterProvider) -> Self {
        let meter = provider.meter("bench-sdk");
        SdkObserver {
            started: meter.u64_counter("bench.sdk.started").build(),
            duration: meter.f64_histogram("bench.sdk.duration").build(),
            sent: meter.u64_histogram("bench.sdk.sent").build(),
            rcvd: meter.u64_histogram("bench.sdk.rcvd").build(),
        }
    }
}

impl CallObserver for SdkObserver {
    type Span = SdkSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> SdkSpan {
        let method = KeyValue::new(
            "grpc.method",
            call.path().trim_start_matches('/').to_owned(),
        );
        self.started.add(1, std::slice::from_ref(&method));
        SdkSpan {
            observer: self.clone(),
            method,
            sent: Cell::new(0),
            rcvd: Cell::new(0),
        }
    }
}

impl CallSpan for SdkSpan {
    fn on_message_received_bytes(&self, size: usize) {
        self.rcvd.set(self.rcvd.get() + size as u64);
    }

    fn on_message_sent_bytes(&self, size: usize) {
        self.sent.set(self.sent.get() + size as u64);
    }

    fn on_end(self, status: &Status, elapsed: Duration) {
        let attributes = [
            self.method.clone(),
            KeyValue::new("grpc.status", format!("{:?}", status.code())),
        ];
        self.observer
            .duration
            .record(elapsed.as_secs_f64(), &attributes);
        self.observer.sent.record(self.sent.get(), &attributes);
        self.observer.rcvd.record(self.rcvd.get(), &attributes);
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    None,
    Sdk,
    Nanometer,
}

/// Calls per second through `slots` slots with `kind` of server observer.
fn run(kind: Kind, slots: usize, seconds: u64, provider: &SdkMeterProvider) -> f64 {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let provider = provider.clone();
    let server = Slots::new("bench", slots)
        .add_server(move |_slot| {
            let builder = Server::builder().listen(any);
            let mut builder = match kind {
                Kind::None => builder,
                Kind::Sdk => builder.observer(SdkObserver::new(&provider)),
                Kind::Nanometer => builder.observer(OtelObserver::new(&provider)),
            };
            builder.add_service(Echo)
        })
        .serve();
    rt::block_on(server.ready()).unwrap();
    let addr = server.local_addrs()[0];
    let stop = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicU64::new(0));
    let clients: Vec<_> = (0..slots)
        .map(|_| {
            let (stop, calls) = (stop.clone(), calls.clone());
            std::thread::spawn(move || {
                rt::block_on(async move {
                    let client = Client::new(
                        Endpoint::from_shared(format!("http://{addr}"))
                            .unwrap()
                            .connect()
                            .await
                            .unwrap(),
                    );
                    let worker = |client: Client<Channel>| {
                        let (stop, calls) = (stop.clone(), calls.clone());
                        async move {
                            while !stop.load(Ordering::Relaxed) {
                                let mut request = Request::new(Num { value: 42 });
                                request
                                    .extensions_mut()
                                    .insert(GrpcMethod::new("bench.Echo", "Echo"));
                                client
                                    .unary(
                                        request,
                                        "/bench.Echo/Echo",
                                        ProstCodec::<Num, Num>::default(),
                                    )
                                    .await
                                    .unwrap();
                                calls.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    };
                    let workers: Vec<_> =
                        (0..8).map(|_| rt::spawn(worker(client.clone()))).collect();
                    for worker in workers {
                        worker.await.unwrap();
                    }
                });
            })
        })
        .collect();
    // Warm up, then count.
    std::thread::sleep(Duration::from_millis(500));
    let start_calls = calls.load(Ordering::Relaxed);
    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(seconds));
    let done = calls.load(Ordering::Relaxed) - start_calls;
    let rate = done as f64 / start.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    for client in clients {
        client.join().unwrap();
    }
    server.shutdown();
    rt::block_on(server).unwrap();
    rate
}

fn main() {
    let seconds = std::env::var("BENCH_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);
    let many = std::thread::available_parallelism().map_or(4, |n| (n.get() / 2).clamp(2, 8));
    let provider = SdkMeterProvider::builder()
        .with_reader(ManualReader::builder().build())
        .build();
    println!(
        "{:<10} {:>6} {:>14} {:>10}",
        "observer", "slots", "calls/s", "vs none"
    );
    for slots in [1, many] {
        let none = run(Kind::None, slots, seconds, &provider);
        for kind in [Kind::None, Kind::Sdk, Kind::Nanometer] {
            let rate = match kind {
                Kind::None => none,
                _ => run(kind, slots, seconds, &provider),
            };
            println!(
                "{:<10} {:>6} {:>14.0} {:>9.1}%",
                format!("{kind:?}"),
                slots,
                rate,
                (rate / none - 1.0) * 100.0
            );
        }
    }
}
