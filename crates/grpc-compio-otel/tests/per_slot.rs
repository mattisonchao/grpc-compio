//! The metrics of a server on slots: `OtelObserver::slot` puts `grpc.slot` on
//! the call metrics of each slot, and `OtelMetrics::per_slot` reports what
//! each slot is doing (`grpc.server.slot.*`, `grpc.slot.info`). Runs on
//! compio and on compio-sim.

mod common;

use std::net::SocketAddr;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::server::{Cpus, Server, Slots};
use grpc_compio::{Request, rt};
use grpc_compio_otel::{OtelMetrics, OtelObserver};

#[test]
fn per_slot_call_metrics_and_slot_metrics() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let provider = metrics.provider().clone();
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let slots = Slots::new("api", 2)
            .cpus(Cpus::Pack)
            .add_server(move |slot| {
                let observer = OtelObserver::new(&provider).slot(&slot);
                // A client observer ignores its slot.
                let client = OtelObserver::client(&provider, "per-slot").slot(&slot);
                assert_eq!(client.target(), Some("dns:///per-slot"));
                let mut server = Server::builder().listen(any).observer(observer);
                server.add_service(Svc)
            })
            .serve();
        slots.ready().await.unwrap();
        let recorder = OtelMetrics::builder().build(metrics.provider());
        recorder.per_slot(slots.stats());
        let client = Client::new(
            Endpoint::from_shared(format!("http://{}", slots.local_addrs()[0]))
                .unwrap()
                .connect_lazy(),
        );
        for _ in 0..4 {
            client
                .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
        }

        // The call metrics carry the slot that ran each call.
        let echo = [("grpc.method", "test.Svc/Echo")];
        let started = metrics.matching("grpc.server.call.started", &echo);
        assert_eq!(started.iter().map(|p| p.value).sum::<u64>(), 4);
        for p in started {
            assert!(p.attributes.iter().any(|(k, _)| k == "grpc.slot"), "{p:?}");
        }

        // One series per slot for each per-slot metric.
        for name in [
            "grpc.server.slot.connections",
            "grpc.server.slot.calls_in_flight",
            "grpc.server.slot.routed_in",
            "grpc.server.slot.routed_out",
            "grpc.slot.info",
        ] {
            let points = metrics.points(name);
            assert_eq!(points.len(), 2, "{name}: {points:?}");
            for p in &points {
                assert!(
                    p.attributes.iter().any(|(k, _)| k == "grpc.slot"),
                    "{name}: {p:?}"
                );
            }
        }
        assert_eq!(metrics.counter("grpc.server.slot.connections", &[]), 1);
        assert_eq!(metrics.unit("grpc.server.slot.connections"), "{connection}");
        assert_eq!(metrics.unit("grpc.server.slot.routed_in"), "{call}");
        // Packed slots are pinned: each names its CPU, once, in grpc.slot.info.
        for p in metrics.points("grpc.slot.info") {
            assert_eq!(p.value, 1);
            assert!(p.attributes.iter().any(|(k, _)| k == "cpu"), "{p:?}");
        }

        client.inner().close();
        slots.shutdown();
        slots.await.unwrap();
    });
}

/// Unpinned slots name no CPU.
#[test]
fn unpinned_slots_name_no_cpu() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let slots = Slots::new("api", 1)
            .add_server(move |_slot| Server::builder().listen(any).add_service(Svc))
            .serve();
        slots.ready().await.unwrap();
        OtelMetrics::builder()
            .build(metrics.provider())
            .per_slot(slots.stats());
        let info = metrics.points("grpc.slot.info");
        assert_eq!(info.len(), 1, "{info:?}");
        assert_eq!(
            info[0].attributes,
            [("grpc.slot".to_owned(), "0".to_owned())]
        );
        slots.shutdown();
        slots.await.unwrap();
    });
}
