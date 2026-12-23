//! A set of slots' metrics: `OtelSlots` on `Slots` and `Slot` reports what
//! each slot is doing (`grpc.server.slot.*`, `grpc.slot.info`), and
//! `OtelObserver::slot` puts `grpc.slots` and `grpc.slot` on each slot's
//! call metrics; two sets of one process keep their own series. Runs on
//! compio and on compio-sim.

mod common;

use std::net::SocketAddr;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::server::{Cpus, Server, Slot, Slots};
use grpc_compio::{Request, rt};
use grpc_compio_otel::{OtelObserver, OtelSlots};

const SLOT_METRICS: [&str; 5] = [
    "grpc.server.slot.connections",
    "grpc.server.slot.calls_in_flight",
    "grpc.server.slot.routed_in",
    "grpc.server.slot.routed_out",
    "grpc.slot.info",
];

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Four echo calls to `addr`.
async fn four_calls(addr: SocketAddr) {
    let client = Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    );
    for _ in 0..4 {
        client
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
    }
    client.inner().close();
}

/// Whether `point` has the attribute `key` with `value`.
fn has(point: &Point, key: &str, value: &str) -> bool {
    point.attributes.iter().any(|(k, v)| k == key && v == value)
}

#[test]
fn two_sets_keep_their_own_slot_and_call_series() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let provider = metrics.provider().clone();
        let data = Slots::new("data", 2)
            .cpus(Cpus::Pack)
            .observer(OtelSlots::new(metrics.provider()))
            .add_server({
                let provider = provider.clone();
                move |slot| {
                    // A client observer ignores its slot.
                    let client = OtelObserver::client(&provider, "slots").slot(&slot);
                    assert_eq!(client.target(), Some("dns:///slots"));
                    Server::builder()
                        .listen(any())
                        .observer(OtelObserver::new(&provider).slot(&slot))
                        .fallback(Svc)
                }
            })
            .serve();
        let control = Slot::new("control")
            .observer(OtelSlots::new(metrics.provider()))
            .add_server(move |slot| {
                Server::builder()
                    .listen(any())
                    .observer(OtelObserver::new(&provider).slot(&slot))
                    .fallback(Svc)
            })
            .serve();
        data.ready().await.unwrap();
        control.ready().await.unwrap();
        four_calls(data.local_addrs()[0]).await;
        four_calls(control.local_addrs()[0]).await;

        // Each set's calls carry its name and their slot.
        let echo = ("grpc.method", "test.Svc/Echo");
        for (set, slots) in [("data", 2), ("control", 1)] {
            let started =
                metrics.matching("grpc.server.call.started", &[echo, ("grpc.slots", set)]);
            assert_eq!(started.iter().map(|p| p.value).sum::<u64>(), 4, "{set}");
            assert!(
                started
                    .iter()
                    .all(|p| p.attributes.iter().any(|(k, _)| k == "grpc.slot"))
            );
            // One series per slot of each set, for each slot metric.
            for name in SLOT_METRICS {
                let points: Vec<_> = metrics
                    .points(name)
                    .into_iter()
                    .filter(|p| has(p, "grpc.slots", set))
                    .collect();
                assert_eq!(points.len(), slots, "{set} {name}: {points:?}");
            }
        }
        assert_eq!(metrics.unit("grpc.server.slot.connections"), "{connection}");
        assert_eq!(metrics.unit("grpc.server.slot.routed_in"), "{call}");
        // Packed slots are pinned: each names its CPU, once, in grpc.slot.info;
        // the control slot, unpinned, names none.
        for p in metrics.points("grpc.slot.info") {
            assert_eq!(p.value, 1);
            let cpu = p.attributes.iter().any(|(k, _)| k == "cpu");
            assert_eq!(cpu, has(&p, "grpc.slots", "data"), "{p:?}");
        }

        // The metrics outlive the slots and the observers: the counts they left.
        data.shutdown();
        data.await.unwrap();
        control.shutdown();
        control.await.unwrap();
        assert_eq!(
            metrics
                .points("grpc.slot.info")
                .iter()
                .filter(|p| has(p, "grpc.slots", "data"))
                .count(),
            2
        );
    });
}

/// One `OtelSlots`, cloned onto two sets, registers the metrics once and
/// reports both sets: one series per slot of each.
#[test]
fn one_otel_slots_reports_every_set_it_is_given() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let slots = OtelSlots::new(metrics.provider());
        let serve = |name: &'static str, observer: OtelSlots| {
            Slots::new(name, 2)
                .observer(observer)
                .add_server(move |_slot| Server::builder().listen(any()).fallback(Svc))
                .serve()
        };
        let left = serve("left", slots.clone());
        let right = serve("right", slots);
        left.ready().await.unwrap();
        right.ready().await.unwrap();
        for set in ["left", "right"] {
            for name in SLOT_METRICS {
                let points: Vec<_> = metrics
                    .points(name)
                    .into_iter()
                    .filter(|p| has(p, "grpc.slots", set))
                    .collect();
                assert_eq!(points.len(), 2, "{set} {name}: {points:?}");
            }
        }
        for p in metrics.points("grpc.slot.info") {
            assert_eq!(p.value, 1, "{p:?}");
        }
        left.shutdown();
        left.await.unwrap();
        right.shutdown();
        right.await.unwrap();
    });
}
