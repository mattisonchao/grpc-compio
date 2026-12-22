//! The placement examples end to end: two slots route calls by a `tenant`
//! header, every call runs on its tenant's slot whichever slot accepted it,
//! and the response names that slot. Runs on compio and on compio-sim;
//! the two slots share one thread here, which works
//! the same as one thread each.

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Placement, RouteKey, Slot};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Request, Response, Status, rt};
use skill_slot_routing::{HashPlacement, Table, TablePlacement, by_header};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The slot that answered.
    #[prost(uint32, tag = "1")]
    slot: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the slot it runs on.
struct Where {
    slot: u32,
}

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        Grpc::new(Codec::default())
            .unary(call, move |_req: Request<Msg>| async move {
                Ok(Response::new(Msg { slot }))
            })
            .await
    }
}

/// Counts the calls a slot ran for another slot, as the skill shows.
#[derive(Clone, Default)]
struct Hops(Rc<Cell<u64>>);

struct Untracked;

impl CallSpan for Untracked {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Hops {
    type Span = Untracked;

    fn on_start(&self, call: &CallInfo<'_>) -> Untracked {
        if call.is_handed_off() {
            self.0.set(self.0.get() + 1);
        }
        Untracked
    }
}

/// A one-shot stop signal for every slot.
#[derive(Clone, Default)]
struct Stop(Rc<RefCell<(bool, Vec<Waker>)>>);

impl Stop {
    fn fire(&self) {
        let wakers = {
            let mut state = self.0.borrow_mut();
            state.0 = true;
            std::mem::take(&mut state.1)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut state = self.0.borrow_mut();
            if state.0 {
                return Poll::Ready(());
            }
            state.1.push(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// The slots of a running test server.
struct Slots {
    addrs: Vec<std::net::SocketAddr>,
    stop: Stop,
    serving: Vec<rt::JoinHandle<Result<(), grpc_compio::transport::Error>>>,
}

impl Slots {
    async fn stop(self) {
        self.stop.fire();
        for serving in self.serving {
            serving.await.unwrap().unwrap();
        }
    }
}

/// Serves every slot of a group, routing by `placement(slot)`, each slot
/// counting the calls handed to it in `hops`.
async fn serve<P: Placement>(slots: u32, placement: impl Fn(&Slot) -> P, hops: &Hops) -> Slots {
    let stop = Stop::default();
    let mut addrs = Vec::new();
    let mut serving = Vec::new();
    for slot in Slot::group(slots) {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        addrs.push(listener.local_addr().unwrap());
        let mut server = Server::builder()
            .slot(&slot)
            .route_by(placement(&slot), by_header("tenant"))
            .observer(hops.clone());
        let stopped = stop.clone().wait();
        let router = server.add_service(Where {
            slot: slot.id().get(),
        });
        serving.push(rt::spawn(async move {
            router.listener(listener).serve_with_shutdown(stopped).await
        }));
    }
    Slots {
        addrs,
        stop,
        serving,
    }
}

fn tenant(name: &str) -> Request<Msg> {
    let mut req = Request::new(Msg::default());
    req.metadata_mut().insert("tenant", name.parse().unwrap());
    req
}

#[test]
fn a_table_places_tenants_and_calls_follow() {
    rt::test(|| async {
        let table = Table::new(2);
        let slots = serve(2, |_slot| TablePlacement::new(&table), &Hops::default()).await;
        let tenants = ["a", "b", "c", "d"];
        for addr in &slots.addrs {
            let channel =
                SlotAwareChannel::new(Endpoint::from_shared(format!("http://{addr}")).unwrap())
                    .route_by(by_header("tenant"));
            let c = Client::new(channel.clone());
            for name in tenants {
                let reply = c
                    .unary(tenant(name), "/test.Where/Ask", Codec::default())
                    .await
                    .unwrap();
                let owner = table.place(RouteKey::from_bytes(name.as_bytes()));
                assert_eq!(reply.into_inner().slot, owner.get());
                // The channel learned where the tenant lives.
                let key = RouteKey::from_bytes(name.as_bytes());
                assert_eq!(channel.cached_slot(key), Some(owner));
            }
            channel.shutdown();
        }
        // Four tenants, two each.
        for slot in 0..2 {
            assert_eq!(table.load(grpc_compio::routing::SlotId::new(slot)), 2);
        }
        slots.stop().await;
    });
}

#[test]
fn a_hash_places_keys_without_a_table() {
    rt::test(|| async {
        let placement = HashPlacement::new(2);
        let slots = serve(2, |slot| HashPlacement::new(slot.count()), &Hops::default()).await;
        let c = Client::new(
            Endpoint::from_shared(format!("http://{}", slots.addrs[1]))
                .unwrap()
                .connect_lazy(),
        );
        for shard in 0..8u64 {
            let reply = c
                .unary(
                    tenant(&shard.to_string()),
                    "/test.Where/Ask",
                    Codec::default(),
                )
                .await
                .unwrap();
            let owner = placement.owner(RouteKey::from(shard));
            let hint = reply.metadata().get("compio-owner-slot").unwrap();
            assert_eq!(hint.to_str().unwrap(), owner.to_string());
            assert_eq!(reply.into_inner().slot, owner.get());
        }
        c.inner().close();
        slots.stop().await;
    });
}

/// `Arc<Table>` crosses threads: one table for every slot's thread.
#[test]
fn the_table_is_shared_across_threads() {
    let table = Table::new(3);
    let threads: Vec<_> = (0..3)
        .map(|_| {
            let table: Arc<Table> = table.clone();
            std::thread::spawn(move || table.place(RouteKey::from(9)))
        })
        .collect();
    let owners: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(owners.iter().all(|owner| *owner == owners[0]));
}

/// A call for slot 1's key, sent to slot 0, hops once and names its owner;
/// the channel then steers the key's calls to slot 1, and they stop hopping.
#[test]
fn steered_calls_stop_hopping() {
    rt::test(|| async {
        let placement = HashPlacement::new(2);
        let hops = Hops::default();
        let slots = serve(2, |slot| HashPlacement::new(slot.count()), &hops).await;
        let shard = (0..u64::MAX)
            .find(|shard| placement.owner(RouteKey::from(*shard)).get() == 1)
            .unwrap();
        let channel = SlotAwareChannel::new(
            Endpoint::from_shared(format!("http://{}", slots.addrs[0])).unwrap(),
        )
        .route_by(by_header("tenant"));
        let c = Client::new(channel.clone());
        let ask = || {
            c.unary(
                tenant(&shard.to_string()),
                "/test.Where/Ask",
                Codec::default(),
            )
        };

        let first = ask().await.unwrap();
        let hint = first.metadata().get("compio-owner-slot").unwrap();
        assert_eq!(hint.to_str().unwrap(), "1");
        assert_eq!(first.into_inner().slot, 1);
        assert_eq!(hops.0.get(), 1, "the first call hopped");

        // The steered connection opens in the background; until it is up,
        // calls take the ordinary connection and hop.
        rt::timeout(Duration::from_secs(10), async {
            while ask()
                .await
                .unwrap()
                .metadata()
                .get("compio-owner-slot")
                .is_some()
            {
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("calls move to a connection steered to slot 1");
        let hopped = hops.0.get();
        for _ in 0..5 {
            let reply = ask().await.unwrap();
            assert!(reply.metadata().get("compio-owner-slot").is_none());
            assert_eq!(reply.into_inner().slot, 1);
        }
        assert_eq!(hops.0.get(), hopped, "steered calls don't hop");
        channel.shutdown();
        slots.stop().await;
    });
}
