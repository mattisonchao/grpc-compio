//! `SlotsObserver`: told once when a set starts, in order, with the set's
//! name and a live view of its slots that outlives it; not told when the
//! plan fails, told already when a slot fails later. And
//! `SlotContext::slots_name`.

use std::sync::{Arc, Mutex};

use grpc_compio::Status;
use grpc_compio::server::{
    Call, Router, Server, Service, Slot, SlotContext, Slots, SlotsObserver, SlotsStats,
};

use super::slots::{any, end_within, expect_config, stop};

/// Answers OK.
struct Fine;

impl Service for Fine {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

/// What observers were told, tagged with who.
type Told = Arc<Mutex<Vec<(&'static str, SlotsStats)>>>;

/// Keeps what it is told in a list, tagged with its own name.
struct Recorder(Told, &'static str);

impl SlotsObserver for Recorder {
    fn on_start(&self, stats: SlotsStats) {
        self.0.lock().unwrap().push((self.1, stats));
    }
}

/// A server on `slot`, at `addr`, noting its set's name in `names`.
fn server<M>(
    slot: &SlotContext<M>,
    names: &Arc<Mutex<Vec<String>>>,
    addr: std::net::SocketAddr,
) -> Router {
    names.lock().unwrap().push(slot.slots_name().to_owned());
    Server::builder().listen(addr).fallback(Fine)
}

const SOON: std::time::Duration = std::time::Duration::from_secs(5);

#[test]
fn observers_are_told_once_in_order_with_the_sets_name() {
    grpc_compio::rt::test(|| async {
        let told = Told::default();
        let names = Arc::new(Mutex::new(Vec::new()));
        let handle = Slots::new("data", 2)
            .observer(Recorder(told.clone(), "first"))
            .observer(Recorder(told.clone(), "second"))
            .add_server({
                let names = names.clone();
                move |slot| server(&slot, &names, any())
            })
            .serve();
        handle.ready().await.unwrap();
        {
            let told = told.lock().unwrap();
            let order: Vec<&str> = told.iter().map(|(who, _)| *who).collect();
            assert_eq!(order, ["first", "second"]);
            for (_, stats) in told.iter() {
                assert_eq!(stats.name(), "data");
                assert_eq!(stats.slots().count(), 2);
            }
            let debug = format!("{:?}", told[0].1);
            assert!(debug.starts_with("SlotsStats { name: \"data\""), "{debug}");
        }
        assert_eq!(*names.lock().unwrap(), ["data", "data"]);
        assert_eq!(handle.stats().name(), "data");
        stop(handle).await;
        // Still readable once the slots stopped.
        let told = told.lock().unwrap();
        assert_eq!(told[0].1.slots().count(), 2);
    });
}

#[test]
fn a_slot_is_a_set_of_its_own_name() {
    grpc_compio::rt::test(|| async {
        let told = Told::default();
        let names = Arc::new(Mutex::new(Vec::new()));
        let handle = Slot::new("control")
            .observer(Recorder(told.clone(), "only"))
            .add_server({
                let names = names.clone();
                move |slot| server(&slot, &names, any())
            })
            .serve();
        handle.ready().await.unwrap();
        assert_eq!(told.lock().unwrap()[0].1.name(), "control");
        assert_eq!(*names.lock().unwrap(), ["control"]);
        stop(handle).await;
    });
}

#[test]
fn slots_that_fail_their_plan_tell_no_observer() {
    grpc_compio::rt::test(|| async {
        let told = Told::default();
        let handle = Slots::new("none", 0)
            .observer(Recorder(told.clone(), "never"))
            .add_server(move |_slot| Server::builder().listen(any()).fallback(Fine))
            .serve();
        expect_config(end_within(handle, SOON).await, "at least one slot");
        assert!(told.lock().unwrap().is_empty());
    });
}

/// A set that fails after its plan (here, a port another socket holds)
/// told its observers already; what they hold reads the stopped set.
#[test]
fn slots_that_fail_to_serve_told_their_observers() {
    grpc_compio::rt::test(|| async {
        let held = std::net::TcpListener::bind(any()).unwrap();
        let addr = held.local_addr().unwrap();
        let told = Told::default();
        let names = Arc::new(Mutex::new(Vec::new()));
        let handle = Slots::new("busy", 2)
            .observer(Recorder(told.clone(), "told"))
            .add_server(move |slot| server(&slot, &names, addr))
            .serve();
        assert!(handle.ready().await.is_err());
        assert!(end_within(handle, SOON).await.is_err());
        let told = told.lock().unwrap();
        assert_eq!(told.len(), 1);
        let stats = &told[0].1;
        assert_eq!(stats.name(), "busy");
        for slot in stats.slots() {
            assert_eq!((slot.connections, slot.calls_in_flight), (0, 0), "{slot:?}");
        }
        drop(held);
    });
}
