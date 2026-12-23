//! grpc-compio-otel's observers under the simulator: the call metrics are
//! recorded through nanometer, whose latency clock is calibrated outside
//! the simulation when the observers are built, and whose durations come
//! from grpc-compio's (virtual) clock. Every seed replays exactly, and the
//! counters see every call.

use std::sync::OnceLock;
use std::time::Duration;

use grpc_compio::client::Grpc as Client;
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status};
use grpc_compio_otel::OtelObserver;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, MetricData, ResourceMetrics, SumDataPoint,
};
use opentelemetry_sdk::metrics::{ManualReader, SdkMeterProvider};

#[derive(Clone, PartialEq, prost::Message)]
struct Ping {
    #[prost(uint64, tag = "1")]
    value: u64,
}

struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "example.Echo";
}

impl Service for Echo {
    fn call_type(&self, method: &str) -> Option<grpc_compio::service::CallType> {
        method
            .starts_with("/example.Echo/Ping")
            .then_some(grpc_compio::service::CallType::Unary)
    }

    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Ping, Ping>::default())
            .unary(call, |request: Request<Ping>| async move {
                rt::sleep(Duration::from_millis(3)).await;
                Ok(Response::new(request.into_inner()))
            })
            .await
    }
}

/// One provider for the process: nanometer's metrics export through the
/// first provider that made them, so every seed reads the same one.
fn pipeline() -> &'static (SdkMeterProvider, std::sync::Arc<ManualReader>) {
    static PIPELINE: OnceLock<(SdkMeterProvider, std::sync::Arc<ManualReader>)> = OnceLock::new();
    PIPELINE.get_or_init(|| {
        let reader = std::sync::Arc::new(ManualReader::builder().build());
        let provider = SdkMeterProvider::builder()
            .with_reader(Shared(reader.clone()))
            .build();
        (provider, reader)
    })
}

/// The counter `name`'s totals: over the series of `method`, and in its
/// overflow series.
fn totals(name: &str, method: &str) -> (u64, u64) {
    use opentelemetry_sdk::metrics::reader::MetricReader;
    let mut collected = ResourceMetrics::default();
    pipeline().1.collect(&mut collected).unwrap();
    let has = |p: &SumDataPoint<u64>, key: &str, value: &str| {
        p.attributes()
            .any(|kv| kv.key.as_str() == key && kv.value.as_str() == value)
    };
    let mut totals = (0, 0);
    for metric in collected.scope_metrics().flat_map(|scope| scope.metrics()) {
        if metric.name() != name {
            continue;
        }
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("{name}: {:?}", metric.data());
        };
        for point in sum.data_points() {
            if has(point, "grpc.method", method) {
                totals.0 += point.value();
            } else if has(point, "otel.metric.overflow", "true") {
                totals.1 += point.value();
            }
        }
    }
    totals
}

/// Checks that the counter `name` counted `calls` calls of `method` since
/// `before` (its [`totals`] then). The process makes at most 2000 series of
/// a counter, and every seed of a sweep adds one: past that, the calls are
/// counted in the overflow series, which the seeds running at the same
/// time count in too.
fn counted(name: &str, method: &str, before: (u64, u64), calls: u64) {
    let now = totals(name, method);
    if now.0 == 0 {
        assert!(now.1 - before.1 >= calls, "{name}: {before:?} -> {now:?}");
    } else {
        assert_eq!(now.0 - before.0, calls, "{name}");
    }
}

#[test]
fn observers_count_every_call_and_replay() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(2)
            .name("otel")
            .start(|_node: NodeCx| async move {
                Server::builder()
                    .observer(OtelObserver::new(&pipeline().0))
                    .add_service(Echo)
            })
            .await
            .unwrap();
        let channel = cluster
            .channel_all()
            .observer(OtelObserver::client(&pipeline().0, "sim:///otel").record_all_methods(true));
        let client = Client::new(channel);
        // Seeds run in parallel in one process, on the same counters: each run
        // calls a method of its own (the server echoes any path).
        let path = format!("/example.Echo/Ping{}", rt::random_u64());
        let method = &path[1..];
        // A seed runs twice (to check that it replays), with the same method.
        let before = (
            totals("grpc.server.call.started", method),
            totals("grpc.client.attempt.started", method),
        );
        for value in 0..40 {
            let request = Request::new(Ping { value });
            let codec = ProstCodec::<Ping, Ping>::default();
            let reply = client.unary(request, &path, codec).await.unwrap();
            assert_eq!(reply.get_ref().value, value);
        }
        counted("grpc.server.call.started", method, before.0, 40);
        counted("grpc.client.attempt.started", method, before.1, 40);
    });
}

/// The process's reader, shared with the provider.
#[derive(Debug)]
struct Shared(std::sync::Arc<ManualReader>);

impl opentelemetry_sdk::metrics::reader::MetricReader for Shared {
    fn register_pipeline(&self, pipeline: std::sync::Weak<opentelemetry_sdk::metrics::Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, rm: &mut ResourceMetrics) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.collect(rm)
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(
        &self,
        kind: opentelemetry_sdk::metrics::InstrumentKind,
    ) -> opentelemetry_sdk::metrics::Temporality {
        self.0.temporality(kind)
    }
}
