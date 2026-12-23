//! Routing by the request message (`Route::ReadMessage`): a call whose key
//! is only in its first message runs on the slot that owns the key, and its
//! handler reads that message as if nothing had happened.

use grpc_compio::routing::{Route, RouteRequest};
use prost::Message;

use super::*;

mod limits;
mod waits;

/// The key is the `shard-id` header when the call has one, else the
/// `value` of its first message. A request without a message has no key.
pub(super) fn by_message(req: &RouteRequest<'_>) -> Route {
    if req.metadata().get("shard-id").is_some() {
        return shard_router(req);
    }
    match req.message() {
        None => Route::ReadMessage,
        Some(_) if req.message_missing() => Route::Here,
        Some(bytes) => match Msg::decode(bytes) {
            Ok(m) => Route::Key(RouteKey::from(m.value as u64)),
            Err(_) => Route::Reject(Status::invalid_argument("not a Msg")),
        },
    }
}

/// The test service of `slot`.
pub(super) fn shard(slot: &SlotContext) -> Shard {
    Shard {
        slot: slot.id().get(),
    }
}

/// `n` slots routing by message over a hash placement; `configure` sets
/// the rest of each server.
pub(super) async fn cluster(n: u32, configure: fn(Server) -> Server) -> Cluster {
    let routing = Routing::Custom(Arc::new(|slot: &SlotContext, server: Server| {
        server
            .route_by(HashPlacement::new(slot.count()), by_message)
            .add_service(shard(slot))
    }));
    Cluster::start(n, routing, configure).await
}

/// `Where` with the key only in the message: the answering slot's
/// `slot/thread`, the owner slot the response names, and the value echoed.
async fn where_by_message(
    c: &Client<Channel>,
    key: u64,
) -> Result<(String, Option<u32>, i64), Status> {
    let reply = c
        .unary(
            Request::new(msg(key as i64)),
            "/test.Shard/Where",
            Codec::default(),
        )
        .await?;
    let hinted = hint(reply.metadata());
    let reply = reply.into_inner();
    Ok((reply.text, hinted, reply.value))
}

#[test]
fn a_key_only_in_the_message_runs_on_its_owner() {
    rt::test(|| async {
        let n = 3;
        let cluster = cluster(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let c = cluster.client(accepting);
            for owner in 0..n {
                let key = placement.key_on(owner);
                let (text, hinted, value) = where_by_message(&c, key).await.unwrap();
                assert_from(&text, owner);
                assert_eq!(hinted, Some(owner), "names the owner, as any keyed call");
                assert_eq!(value, key as i64, "the handler read the message intact");
            }
            c.inner().close();
        }
        // Every call ran once, on its owner.
        let ended = cluster.settled("/test.Shard/Where", (n * n) as usize).await;
        assert_eq!(ended.len(), (n * n) as usize);
        assert!(ended.iter().all(|&(_, code)| code == Code::Ok));
        cluster.stop().await;
    });
}

#[test]
fn a_header_key_is_used_without_reading_the_message() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, plain).await;
        let placement = HashPlacement::new(n);
        let c = cluster.client(0);
        // The header names slot 1's key, the message slot 0's: the header
        // wins, and the router never asks for the message.
        let mut req = keyed(msg(placement.key_on(0) as i64), placement.key_on(1));
        req.metadata_mut().insert("x", "y".parse().unwrap());
        let reply = c
            .unary(req, "/test.Shard/Where", Codec::default())
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn the_first_message_routes_every_kind_of_stream() {
    rt::test(|| async {
        let n = 3;
        let cluster = cluster(n, plain).await;
        let placement = HashPlacement::new(n);
        let key = placement.key_on(2) as i64;
        let c = cluster.client(0);

        // Server streaming: every message comes from the owner.
        let ticks = c
            .server_streaming(
                Request::new(msg(key)),
                "/test.Shard/Ticks",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(ticks.metadata()), Some(2));
        let ticks: Vec<Msg> = ticks
            .into_inner()
            .take(3)
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(ticks.len(), 3);
        for tick in &ticks {
            assert_from(&tick.text, 2);
        }

        // Client streaming: the first message decides; the later ones go
        // to the same handler, whatever their values.
        let values = [key, 1, 2, 3, 1000];
        let input = futures_util::stream::iter(values.map(msg));
        let sum = c
            .client_streaming(Request::new(input), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_from(&sum.text, 2);
        assert_eq!(
            sum.value,
            values.iter().sum::<i64>(),
            "every message arrived"
        );

        // Bidirectional: each message comes back from the owner, in order.
        let input = futures_util::stream::iter([key, 5, 6].map(msg));
        let echoed: Vec<Msg> = c
            .streaming(Request::new(input), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap()
            .into_inner()
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(
            echoed.iter().map(|m| m.value).collect::<Vec<_>>(),
            [key, 5, 6]
        );
        for m in &echoed {
            assert_from(&m.text, 2);
        }
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn a_request_without_a_message_runs_where_it_arrived() {
    rt::test(|| async {
        let cluster = cluster(3, plain).await;
        let c = cluster.client(1);
        // No message at all: `message_missing`, and the router keeps it here.
        let none = futures_util::stream::iter(Vec::<Msg>::new());
        let sum = c
            .client_streaming(Request::new(none), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_from(&sum.text, 1);
        assert_eq!(sum.value, 0);
        // An empty message is a message: its key is 0.
        let owner = HashPlacement::new(3).owner(0).get();
        let reply = c
            .unary(
                Request::new(Msg::default()),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, owner);
        c.inner().close();
        cluster.stop().await;
    });
}

/// Resolves every key by hashing it, and records the message each resolve
/// saw.
#[derive(Clone)]
struct Recording {
    slots: u32,
    seen: Arc<Mutex<Vec<Option<Vec<u8>>>>>,
}

impl Placement for Recording {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Miss
    }

    fn resolve(
        &self,
        key: RouteKey,
        req: &RouteRequest<'_>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<SlotId>>>> {
        self.seen
            .lock()
            .unwrap()
            .push(req.message().map(<[u8]>::to_vec));
        let owner = HashPlacement::new(self.slots).owner(key.get());
        Box::pin(async move { Some(owner) })
    }
}

#[test]
fn the_placement_resolves_with_the_message() {
    rt::test(|| async {
        let seen: Arc<Mutex<Vec<Option<Vec<u8>>>>> = Arc::default();
        let recorded = seen.clone();
        let routing = Routing::Custom(Arc::new(move |slot: &SlotContext, server: Server| {
            let placement = Recording {
                slots: slot.count(),
                seen: recorded.clone(),
            };
            server
                .route_by(placement, by_message)
                .add_service(shard(slot))
        }));
        let cluster = Cluster::start(2, routing, plain).await;
        let key = HashPlacement::new(2).key_on(1);
        let (text, _, value) = where_by_message(&cluster.client(0), key).await.unwrap();
        assert_from(&text, 1);
        assert_eq!(value, key as i64);
        // The accepting slot resolved it with the message, and so did the
        // owner, looking the key up again.
        let seen = seen.lock().unwrap().clone();
        let expected = Some(msg(key as i64).encode_to_vec());
        assert_eq!(seen, [expected.clone(), expected]);
        cluster.stop().await;
    });
}

#[test]
fn a_stale_owner_gives_the_call_back_with_its_message() {
    rt::test(|| async {
        // Slot 0 still thinks slot 1 owns key 7, which moved to slot 2.
        let stale = Arc::new(Stale {
            owners: Mutex::new(HashMap::from([(RouteKey::from(7), SlotId::new(2))])),
            stale: SlotId::new(0),
            wrong: SlotId::new(1),
            lag: AtomicU32::new(1),
        });
        let views = stale.clone();
        let routing = Routing::Custom(Arc::new(move |slot: &SlotContext, server: Server| {
            let view = View {
                stale: views.clone(),
                me: slot.id(),
            };
            server.route_by(view, by_message).add_service(shard(slot))
        }));
        let cluster = Cluster::start(3, routing, plain).await;
        let (text, hinted, value) = where_by_message(&cluster.client(0), 7).await.unwrap();
        assert_from(&text, 2);
        assert_eq!(hinted, Some(2));
        assert_eq!(value, 7, "the message went there and back intact");
        assert_eq!(stale.lag.load(Ordering::SeqCst), 0, "slot 1 gave it back");
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(2, Code::Ok)]
        );
        cluster.stop().await;
    });
}

#[test]
fn a_router_that_asks_twice_fails_the_call_internal() {
    rt::test(|| async {
        let routing = Routing::Custom(Arc::new(|slot: &SlotContext, server: Server| {
            server
                .route_by(HashPlacement::new(slot.count()), |_: &RouteRequest<'_>| {
                    Route::ReadMessage
                })
                .add_service(shard(slot))
        }));
        let cluster = Cluster::start(2, routing, plain).await;
        let c = cluster.client(0);
        let err = where_by_message(&c, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        // Again: the server warned once, and answers the same.
        let err = where_by_message(&c, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        assert!(
            cluster.ended("/test.Shard/Where").is_empty(),
            "the handler never ran"
        );
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn route_without_a_placement_reads_the_message_too() {
    rt::test(|| async {
        // Negative values are refused; the rest run where they arrive.
        let routing = Routing::Custom(Arc::new(|slot: &SlotContext, server: Server| {
            server
                .route(|req: &RouteRequest<'_>| match req.message() {
                    None => Route::ReadMessage,
                    Some(bytes) => match Msg::decode(bytes) {
                        Ok(m) if m.value < 0 => {
                            Route::Reject(Status::permission_denied("negative"))
                        }
                        _ => Route::Here,
                    },
                })
                .add_service(shard(slot))
        }));
        let cluster = Cluster::start(2, routing, plain).await;
        let c = cluster.client(1);
        let (text, hinted, _) = where_by_message(&c, 5).await.unwrap();
        assert_from(&text, 1);
        assert_eq!(hinted, None);
        let err = c
            .unary(Request::new(msg(-1)), "/test.Shard/Where", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn many_keys_from_many_slots_each_run_once_on_their_owner() {
    rt::test(|| async {
        let n = 4;
        let cluster = cluster(n, plain).await;
        let placement = HashPlacement::new(n);
        let clients: Vec<_> = (0..n).map(|slot| cluster.client(slot)).collect();
        let calls = (0..64u64).map(|key| {
            let c = &clients[(key % u64::from(n)) as usize];
            async move {
                let (text, _, value) = where_by_message(c, key).await.unwrap();
                assert_from(&text, placement.owner(key).get());
                assert_eq!(value, key as i64);
            }
        });
        futures_util::future::join_all(calls).await;
        let ended = cluster.settled("/test.Shard/Where", 64).await;
        assert_eq!(ended.len(), 64, "each call ran once");
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

#[test]
fn a_slot_aware_channel_finds_message_keys_too() {
    rt::test(|| async {
        let n = 3;
        let cluster = cluster(n, plain).await;
        let placement = HashPlacement::new(n);
        let endpoint = Endpoint::from_shared(format!("http://{}", cluster.addrs[0])).unwrap();
        // The same router as the server's: on the client, a unary call's
        // message is at hand, so the channel finds the key and learns its
        // owner slot from the answer.
        let channel = SlotAwareChannel::new(endpoint).route_by(by_message);
        let c = Client::new(channel.clone());
        for owner in 0..n {
            let key = placement.key_on(owner);
            let reply = c
                .unary(
                    Request::new(msg(key as i64)),
                    "/test.Shard/Where",
                    Codec::default(),
                )
                .await
                .unwrap();
            assert_from(&reply.into_inner().text, owner);
            let learned = channel.cached_slot(RouteKey::from(key));
            assert_eq!(learned, Some(SlotId::new(owner)));
        }
        drop(c);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_call_for_no_service_is_answered_unimplemented_unread() {
    rt::test(|| async {
        let cluster = cluster(2, plain).await;
        let c = cluster.client(0);
        let err = c
            .unary(Request::new(msg(1)), "/test.Nope/Where", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn a_message_read_within_the_calls_deadline_routes_it() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, plain).await;
        let key = HashPlacement::new(n).key_on(1);
        let c = cluster.client(0);
        let mut req = Request::new(msg(key as i64));
        req.set_timeout(Duration::from_secs(10));
        let reply = c
            .unary(req, "/test.Shard/Where", Codec::default())
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        c.inner().close();
        cluster.stop().await;
    });
}
