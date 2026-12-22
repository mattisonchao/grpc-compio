//! Placement changes: stale owners, moving placements, owners not serving, and slot-aware channels.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use grpc_compio::routing::RouteRequest;

use super::*;

#[test]
fn stale_owner_bounces_the_call_back() {
    rt::test(|| async {
        // Slot 0 still thinks slot 1 owns key 7, which moved to slot 2.
        let stale = Arc::new(Stale {
            owners: Mutex::new(HashMap::from([(RouteKey::from(7), SlotId::new(2))])),
            stale: SlotId::new(0),
            wrong: SlotId::new(1),
            lag: AtomicU32::new(1),
        });
        let cluster = Cluster::start(3, Routing::Views(stale.clone()), plain).await;
        let c = cluster.client(0);
        let (text, hinted) = where_is(&c, Some(7)).await.unwrap();
        assert_from(&text, 2);
        assert_eq!(hinted, Some(2), "names the slot that really owns it");
        assert_eq!(stale.lag.load(Ordering::SeqCst), 0);
        // Slot 1 gave it back without running it.
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(2, Code::Ok)]
        );

        // Stale for longer than the hand-offs allow: the call fails, unrun.
        stale.lag.store(100, Ordering::SeqCst);
        let err = where_is(&c, Some(7)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(hint(err.metadata()).is_none());
        // The first hand-off and four more lookups on slot 0 after bounces.
        assert_eq!(stale.lag.load(Ordering::SeqCst), 100 - 5);
        assert_eq!(cluster.ended("/test.Shard/Where").len(), 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn moving_placement_under_load() {
    rt::test(|| async {
        // Keys move between slots 1..n, never to slot 0, so no call may run
        // on slot 0, which accepts half of them.
        let n = 4;
        let keys = 8u64;
        let stale = Arc::new(Stale {
            owners: Mutex::new(
                (0..keys)
                    .map(|k| (RouteKey::from(k), SlotId::new(1)))
                    .collect(),
            ),
            stale: SlotId::new(n),
            wrong: SlotId::new(0),
            lag: AtomicU32::new(0),
        });
        let cluster = Cluster::start(n, Routing::Views(stale.clone()), plain).await;
        let moving = Arc::new(AtomicBool::new(true));
        let mover = {
            let (stale, moving) = (stale.clone(), moving.clone());
            rt::spawn(async move {
                let mut step = 0u64;
                while moving.load(Ordering::SeqCst) {
                    let key = step % keys;
                    let to = SlotId::new(1 + ((step / keys + key) % (n as u64 - 1)) as u32);
                    stale.owners.lock().unwrap().insert(RouteKey::from(key), to);
                    step += 1;
                    rt::sleep(Duration::from_micros(300)).await;
                }
            })
        };
        let clients: Vec<_> = (0..n).map(|slot| cluster.client(slot)).collect();
        let calls = 120u64;
        let codes = futures_util::future::join_all((0..calls).map(|i| {
            let c = &clients[if i % 2 == 0 {
                0
            } else {
                (i % n as u64) as usize
            }];
            async move {
                match where_is(c, Some(i % keys)).await {
                    Ok(_) => Code::Ok,
                    Err(status) => status.code(),
                }
            }
        }))
        .await;
        moving.store(false, Ordering::SeqCst);
        mover.await.unwrap();
        // Every call ran on a slot that owned its key when it arrived there,
        // or gave up after a few bounces.
        let ok = codes.iter().filter(|c| **c == Code::Ok).count();
        assert!(
            codes
                .iter()
                .all(|c| matches!(c, Code::Ok | Code::Unavailable)),
            "{codes:?}"
        );
        assert!(ok > calls as usize / 2, "only {ok} of {calls} calls ran");
        assert_eq!(cluster.ended("/test.Shard/Where").len(), ok);
        assert!(
            cluster
                .ended("/test.Shard/Where")
                .iter()
                .all(|(slot, _)| *slot != 0),
            "a call ran on slot 0, which owns no key"
        );
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

#[test]
fn owner_not_serving_fails_with_unavailable() {
    rt::test(|| async {
        let cluster = Cluster::hashed_with(2, 1).await;
        cluster.stop_alone(1).await;
        let c = cluster.client(0);
        let placement = HashPlacement::new(2);
        let err = where_is(&c, Some(placement.key_on(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // Calls slot 0 owns still run.
        let key = placement.key_on(0);
        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 0);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn a_slot_aware_channel_learns_the_owner_slots() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let endpoint = Endpoint::from_shared(format!("http://{}", cluster.addrs[0])).unwrap();
        let channel = SlotAwareChannel::new(endpoint).route_by(shard_router);
        let c = Client::new(channel.clone());
        for key in 0..12u64 {
            assert_eq!(channel.cached_slot(RouteKey::from(key)), None);
            let reply = c
                .unary(keyed(msg(0), key), "/test.Shard/Where", Codec::default())
                .await
                .unwrap();
            assert_from(&reply.into_inner().text, placement.owner(key).get());
            assert_eq!(
                channel.cached_slot(RouteKey::from(key)),
                Some(placement.owner(key))
            );
        }
        drop(c);
        channel.shutdown();
        cluster.stop().await;
    });
}

/// What one slot's placement answers for any key, in turn; the last for
/// good.
#[derive(Clone)]
struct Says(Rc<RefCell<VecDeque<Lookup>>>);

impl Placement for Says {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        let mut says = self.0.borrow_mut();
        if says.len() > 1 {
            says.pop_front().expect("one")
        } else {
            *says.front().expect("one")
        }
    }
}

/// Answers OK, and says on which slot.
struct Ran(SlotId);

impl Service for Ran {
    async fn call(&self, _call: Call) -> Status {
        Status::ok(format!("slot {}", self.0))
    }
}

/// The slots' placements may disagree about who owns a key, and a slot's
/// server may have none: a handed call runs where the slot that has it says
/// it may.
#[test]
fn a_handed_call_runs_where_the_slot_that_has_it_says() {
    rt::test(|| async {
        let to = |slot: u32| Lookup::Slot(SlotId::new(slot));
        // What slots 0 (which accepts) and 1 say, and who runs the call.
        let cases = [
            // Slot 1's server doesn't route.
            (vec![to(1)], None, 1, Some(1)),
            (vec![to(1)], Some(vec![Lookup::Here]), 1, Some(1)),
            // Slot 1 gives it back, and slot 0 no longer knows better.
            (vec![to(1), Lookup::Here], Some(vec![to(0)]), 0, None),
        ];
        for (zero, one, ran, named) in cases {
            let says = [Some(zero), one];
            let (slots, addrs) = common::on_own_ports(2, move |slot| {
                let mut server = Server::builder();
                if let Some(says) = says[slot.id().get() as usize].clone() {
                    let says = Says(Rc::new(RefCell::new(says.into())));
                    server = server.route_by(says, shard_router);
                }
                server.fallback(Ran(slot.id()))
            })
            .await;
            let mut h2 = connect(addrs[0]).await;
            let request = request("/test.Any/Call", &[("shard-id", "7")]);
            let status = common::call(&mut h2, request, Bytes::new()).await.status();
            assert_eq!(status.message(), format!("slot {ran}"));
            assert_eq!(hint(status.metadata()), named);
            drop(h2);
            common::stop_slots(slots).await;
        }
    });
}

/// One slot's placement: looks up as [`Says`], and resolves by the call:
/// `NewTerm` places the key on slot 1, any other method doesn't.
#[derive(Clone)]
struct ByMethod {
    says: Says,
    me: SlotId,
    /// The calls resolved, by any slot: the slot, the path, and the key's
    /// header.
    resolved: Arc<Mutex<Vec<(u32, String, String)>>>,
}

impl Placement for ByMethod {
    fn lookup(&self, key: RouteKey) -> Lookup {
        self.says.lookup(key)
    }

    fn resolve(
        &self,
        _key: RouteKey,
        req: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let shard = req.metadata().get("shard-id").expect("the key's header");
        let shard = shard.to_str().unwrap().to_owned();
        let call = (self.me.get(), req.path().to_owned(), shard);
        self.resolved.lock().unwrap().push(call);
        let creates = req.path().ends_with("/NewTerm");
        Box::pin(async move { creates.then_some(SlotId::new(1)) })
    }
}

/// `resolve` sees the call, on whichever slot the lookup misses, and again
/// after an owner gave the call back.
#[test]
fn resolve_places_a_key_only_for_a_call_that_creates_it() {
    let to = |slot: u32| Lookup::Slot(SlotId::new(slot));
    rt::test(move || async move {
        // The method, what slots 0 (which accepts) and 1 look up, which slot
        // resolves, which runs the call, and the owner the response names.
        let cases = [
            ("Read", vec![Lookup::Miss], vec![to(1)], 0, 0, None),
            ("NewTerm", vec![Lookup::Miss], vec![to(1)], 0, 1, Some(1)),
            // The owner misses.
            ("NewTerm", vec![to(1)], vec![Lookup::Miss], 1, 1, Some(1)),
            // A stale owner gives it back.
            (
                "NewTerm",
                vec![to(1), Lookup::Miss],
                vec![to(0), to(1)],
                0,
                1,
                Some(1),
            ),
            ("Read", vec![to(1), Lookup::Miss], vec![to(0)], 0, 0, None),
        ];
        for (method, zero, one, resolves, ran, named) in cases {
            let says = [zero, one];
            let resolved = Arc::<Mutex<Vec<_>>>::default();
            let seen = resolved.clone();
            let (slots, addrs) = common::on_own_ports(2, move |slot| {
                let says = says[slot.id().get() as usize].clone();
                let placement = ByMethod {
                    says: Says(Rc::new(RefCell::new(says.into()))),
                    me: slot.id(),
                    resolved: resolved.clone(),
                };
                Server::builder()
                    .route_by(placement, shard_router)
                    .fallback(Ran(slot.id()))
            })
            .await;
            let mut h2 = connect(addrs[0]).await;
            let path = format!("/test.Any/{method}");
            let request = request(&path, &[("shard-id", "7")]);
            let status = common::call(&mut h2, request, Bytes::new()).await.status();
            assert_eq!(status.message(), format!("slot {ran}"), "{method}");
            assert_eq!(hint(status.metadata()), named, "{method}");
            let seen = std::mem::take(&mut *seen.lock().unwrap());
            assert_eq!(seen, [(resolves, path, "7".to_owned())]);
            drop(h2);
            common::stop_slots(slots).await;
        }
    });
}
