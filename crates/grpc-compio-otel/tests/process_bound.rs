//! The process's bound on the series of a metric, across observers. A test
//! binary of its own: once the bound is reached, every new series in the
//! process goes to the overflow series, which other tests would see.

mod common;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client, TelemetryLabel};
use grpc_compio::server::Server;
use grpc_compio::{GrpcMethod, Request, rt};
use grpc_compio_otel::OtelObserver;

const ATTEMPT_STARTED: &str = "grpc.client.attempt.started";

/// Across observers, the process makes at most 2000 series of a metric,
/// its overflow series included, which is also the SDK's default
/// cardinality limit: past the process's bound, calls count in the overflow
/// series, and the SDK exports every one of them.
#[test]
fn series_past_the_process_bound_all_count() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        // Three observers of 700 series each, under their own bound (1024).
        let (observers, labels) = (3, 700);
        for observer in 0..observers {
            let observer = OtelObserver::client(metrics.provider(), format!("process-{observer}"))
                .optional_labels(["grpc.client.call.custom"]);
            let channel = Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .connect_lazy()
                .observer(observer);
            let client = Client::new(channel);
            for i in 0..labels {
                let mut request = Request::new(num(1));
                request
                    .extensions_mut()
                    .insert(GrpcMethod::new("test.Svc", "Echo"));
                request
                    .extensions_mut()
                    .insert(TelemetryLabel::new(format!("label-{i}")));
                client
                    .unary(request, "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap();
            }
        }
        let overflow = metrics.counter(ATTEMPT_STARTED, &[("otel.metric.overflow", "true")]);
        assert!(overflow > 0, "the process's bound was reached");
        let counted: u64 = metrics
            .points(ATTEMPT_STARTED)
            .iter()
            .map(|p| p.value)
            .sum();
        assert_eq!(counted, observers * labels);
        server.shutdown().await;
    });
}
