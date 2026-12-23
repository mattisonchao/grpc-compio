//! The placement examples end to end: two slots route calls by a `tenant`
//! header, every call runs on its tenant's slot whichever slot accepted it,
//! and the response names that slot.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Placement, RouteKey, Router, SlotId};
use grpc_compio::server::{
    Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service, SlotContext, Slots,
    SlotsHandle,
};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Request, Response, Status, rt};
use prost::Message;
use skill_slot_routing::{HashPlacement, Table, TablePlacement, by_header, by_header_or_message};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The slot that answered.
    #[prost(uint32, tag = "1")]
    slot: u32,
    /// The tenant, for clients that send it in the message.
    #[prost(uint64, tag = "2")]
    tenant: u64,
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
                Ok(Response::new(Msg {
                    slot,
                    ..Msg::default()
                }))
            })
            .await
    }
}

/// Counts the calls a slot ran for another slot, as the skill shows.
#[derive(Clone, Default)]
struct Hops(Arc<AtomicU64>);

struct Untracked;

impl CallSpan for Untracked {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Hops {
    type Span = Untracked;

    fn on_start(&self, call: &CallInfo<'_>) -> Untracked {
        if call.is_handed_off() {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        Untracked
    }
}

/// Two slots, each serving on a port of its own, so a test picks the slot
/// that accepts a call.
struct Running {
    addrs: Vec<SocketAddr>,
    slots: SlotsHandle,
}

impl Running {
    async fn stop(self) {
        self.slots.shutdown();
        self.slots.await.unwrap();
    }
}

/// Serves on two slots, routing by `placement(slot)`, each slot counting the
/// calls handed to it in `hops`.
async fn serve<P: Placement>(
    placement: impl Fn(&SlotContext) -> P + Send + Sync + 'static,
    hops: &Hops,
) -> Running {
    serve_routed(placement, hops, || by_header("tenant")).await
}

/// As [`serve`], routing by the router `router` makes.
async fn serve_routed<P: Placement, R: Router>(
    placement: impl Fn(&SlotContext) -> P + Send + Sync + 'static,
    hops: &Hops,
    router: fn() -> R,
) -> Running {
    let (hops, placement) = (hops.clone(), Arc::new(placement));
    let (sender, bound) = std::sync::mpsc::channel();
    let slots = Slots::new("where", 2)
        .add_server(move |slot| {
            let (hops, placement, sender) = (hops.clone(), placement.clone(), sender.clone());
            async move {
                let any = "127.0.0.1:0".parse()?;
                let listener = Listener::bind(any, ListenerOptions::new()).await?;
                sender.send((slot.id(), listener.local_addr()?))?;
                Ok(Server::builder()
                    .listener(listener)
                    .route_by(placement(&slot), router())
                    .observer(hops)
                    .add_service(Where {
                        slot: slot.id().get(),
                    }))
            }
        })
        .serve();
    slots.ready().await.unwrap();
    let mut addrs: Vec<(SlotId, SocketAddr)> = bound.try_iter().collect();
    addrs.sort_unstable();
    Running {
        addrs: addrs.into_iter().map(|(_, addr)| addr).collect(),
        slots,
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
        let of_slots = table.clone();
        let slots = serve(
            move |_slot| TablePlacement::new(&of_slots),
            &Hops::default(),
        )
        .await;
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
            assert_eq!(table.load(SlotId::new(slot)), 2);
        }
        slots.stop().await;
    });
}

#[test]
fn a_hash_places_keys_without_a_table() {
    rt::test(|| async {
        let placement = HashPlacement::new(2);
        let slots = serve(|slot| HashPlacement::new(slot.count()), &Hops::default()).await;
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
        let slots = serve(|slot| HashPlacement::new(slot.count()), &hops).await;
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
        assert_eq!(hops.0.load(Ordering::Relaxed), 1, "the first call hopped");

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
        let hopped = hops.0.load(Ordering::Relaxed);
        for _ in 0..5 {
            let reply = ask().await.unwrap();
            assert!(reply.metadata().get("compio-owner-slot").is_none());
            assert_eq!(reply.into_inner().slot, 1);
        }
        assert_eq!(
            hops.0.load(Ordering::Relaxed),
            hopped,
            "steered calls don't hop"
        );
        channel.shutdown();
        slots.stop().await;
    });
}

/// The tenant in a `Msg`, for clients that send it only there.
fn tenant_in(message: &[u8]) -> Option<RouteKey> {
    let msg = Msg::decode(message).ok()?;
    (msg.tenant != 0).then(|| RouteKey::from(msg.tenant))
}

#[test]
fn a_key_only_in_the_message_is_routed_too() {
    rt::test(|| async {
        let hops = Hops::default();
        let running = serve_routed(
            |slot: &SlotContext| HashPlacement::new(slot.count()),
            &hops,
            || by_header_or_message("tenant", tenant_in),
        )
        .await;
        let placement = HashPlacement::new(2);
        let client = Client::new(
            Endpoint::from_shared(format!("http://{}", running.addrs[0]))
                .unwrap()
                .connect_lazy(),
        );
        for tenant in 1..=8u64 {
            let owner = placement.owner(RouteKey::from(tenant)).get();
            // The tenant in the message only.
            let req = Request::new(Msg {
                tenant,
                ..Msg::default()
            });
            let reply = client
                .unary(req, "/test.Where/Where", Codec::default())
                .await
                .unwrap();
            assert_eq!(reply.into_inner().slot, owner, "tenant {tenant}");
        }
        drop(client);
        running.stop().await;
    });
}
