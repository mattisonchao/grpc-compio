//! Moving a key between slots with `Placement` alone (no API of its own):
//! a fenced key's lookup misses, so its calls wait in `resolve` until the
//! placement names the new owner, and are then handed there; a stale view
//! costs one hop, and the owner the response names corrects a
//! `SlotAwareChannel`; a held call's deadline still applies.

use crate::common;

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::placements::shard_router;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Lookup, Placement, RouteKey, Slot, SlotId};
use grpc_compio::server::{Call, Grpc, NamedService, PerSlot, PerSlotServer, Server, Service};
use grpc_compio::{Code, Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The reply: the slot that ran the call.
    #[prost(uint32, tag = "1")]
    slot: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// Names the slot it runs on.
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

/// Who owns each key, as the test sets it: a key with no entry is on slot
/// 0, and `None` fences it (the key is moving). Every slot reads the same
/// table; a real placement keeps a copy per slot.
#[derive(Clone, Default)]
struct Fences {
    owners: Arc<Mutex<HashMap<u64, Option<u32>>>>,
}

impl Fences {
    fn set(&self, key: u64, owner: Option<u32>) {
        self.owners.lock().unwrap().insert(key, owner);
    }

    fn owner(&self, key: u64) -> Option<u32> {
        self.owners
            .lock()
            .unwrap()
            .get(&key)
            .copied()
            .unwrap_or(Some(0))
    }
}

impl Placement for Fences {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match self.owner(key.get()) {
            Some(slot) => Lookup::Slot(SlotId::new(slot)),
            None => Lookup::Miss,
        }
    }

    /// Waits until the key is no longer fenced.
    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let fences = self.clone();
        Box::pin(async move {
            loop {
                if let Some(slot) = fences.owner(key.get()) {
                    return Some(SlotId::new(slot));
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
    }
}

/// A server of two slots routing by `fences`.
fn serve(fences: &Fences) -> PerSlotServer {
    let fences = fences.clone();
    PerSlot::new(2)
        .serve("127.0.0.1:0".parse().unwrap(), move |slot: Slot| {
            Server::builder()
                .slot(&slot)
                .route_by(fences.clone(), shard_router)
                .add_service(Where {
                    slot: slot.id().get(),
                })
        })
        .unwrap()
}

/// A call for `key`, within `timeout`: the slot that ran it, and the owner
/// the response named.
async fn ask<C: grpc_compio::client::GrpcService>(
    client: &Client<C>,
    key: u64,
    timeout: Option<Duration>,
) -> Result<(u32, Option<u32>), Status> {
    let mut req = Request::new(Msg::default());
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    if let Some(timeout) = timeout {
        req.set_timeout(timeout);
    }
    let reply = client
        .unary(req, "/test.Where/Ask", Codec::default())
        .await?;
    let hint = reply
        .metadata()
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    Ok((reply.into_inner().slot, hint))
}

fn client(server: &PerSlotServer) -> Client<grpc_compio::client::Channel> {
    let addr = server.local_addr().unwrap();
    Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    )
}

/// A fenced key's call waits in `resolve`, and runs on the slot the
/// placement names once the fence lifts.
#[test]
fn a_fenced_call_waits_and_runs_on_the_new_owner() {
    rt::test(|| {
        common::with_slots(2, async {
            let fences = Fences::default();
            let server = serve(&fences);
            let c = Rc::new(client(&server));
            assert_eq!(ask(&c, 5, None).await.unwrap().0, 0);
            fences.set(5, None);
            let done = Rc::new(Cell::new(false));
            let held = {
                let (c, done) = (c.clone(), done.clone());
                rt::spawn(async move {
                    let answered = ask(&c, 5, None).await;
                    done.set(true);
                    answered
                })
            };
            rt::sleep(Duration::from_millis(200)).await;
            assert!(!done.get(), "the call waits while the key is fenced");
            // Other keys go on.
            assert_eq!(ask(&c, 6, None).await.unwrap().0, 0);
            fences.set(5, Some(1));
            let (slot, hint) = rt::timeout(Duration::from_secs(10), held)
                .await
                .expect("released once the fence lifts")
                .unwrap()
                .unwrap();
            assert_eq!((slot, hint), (1, Some(1)), "handed to the new owner");
            assert_eq!(ask(&c, 5, None).await.unwrap().0, 1);
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

/// A held call's deadline runs while it waits: it ends `DeadlineExceeded`.
#[test]
fn a_held_call_still_meets_its_deadline() {
    rt::test(|| {
        common::with_slots(2, async {
            let fences = Fences::default();
            let server = serve(&fences);
            let c = client(&server);
            // Connected first, so the deadline covers only the wait.
            assert_eq!(ask(&c, 7, None).await.unwrap().0, 0);
            fences.set(7, None);
            let started = rt::now();
            let status = ask(&c, 7, Some(Duration::from_millis(300)))
                .await
                .expect_err("the key never unfences");
            assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
            assert!(rt::now() - started >= Duration::from_millis(300));
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

/// After a move, a `SlotAwareChannel` whose hint is stale sends the call
/// to the old owner: it costs one hop there, the response names the new
/// owner, and the channel's next calls go straight to it.
#[test]
fn a_stale_view_costs_one_hop_and_the_hint_corrects_it() {
    rt::test(|| {
        common::with_slots(2, async {
            let fences = Fences::default();
            fences.set(9, Some(1));
            let server = serve(&fences);
            let addr = server.local_addr().unwrap();
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let channel = SlotAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            // Learn slot 1, and wait for the steered connection to it.
            rt::timeout(Duration::from_secs(10), async {
                while ask(&c, 9, None).await.unwrap() != (1, None) {
                    rt::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("calls move to the connection steered to slot 1");
            let hops = |server: &PerSlotServer| -> u64 {
                server.stats().slots().map(|slot| slot.routed_out).sum()
            };
            let before = hops(&server);
            // The key moves to slot 0; the channel still says 1.
            fences.set(9, Some(0));
            assert_eq!(channel.cached_slot(RouteKey::from(9)), Some(SlotId::new(1)));
            assert_eq!(ask(&c, 9, None).await.unwrap(), (0, Some(0)));
            assert_eq!(hops(&server) - before, 1, "one hop");
            assert_eq!(channel.cached_slot(RouteKey::from(9)), Some(SlotId::new(0)));
            // Then straight to slot 0, once its steered connection is up.
            rt::timeout(Duration::from_secs(10), async {
                while ask(&c, 9, None).await.unwrap() != (0, None) {
                    rt::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("calls move to the connection steered to slot 0");
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}
