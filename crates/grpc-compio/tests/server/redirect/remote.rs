//! Keys another server owns (`Lookup::Remote`): the call ends `UNAVAILABLE`
//! with the redirect trailers, its handler never run and its body unread, on
//! every kind of call, after `Route::ReadMessage`, and from a slot the call
//! was handed to. The server a redirect names checks the key again.

use std::sync::atomic::AtomicUsize;

use common::placements::RemotePlacement;
use futures_util::Stream;
use grpc_compio::routing::{KeyRange, RemoteTarget, Route, RouteRequest};

use super::by_message::by_message;
use super::*;

/// The server the far keys live on, in the tests that don't follow it.
const OWNER: &str = "owner.example:7000";

/// The keys [`OWNER`] owns: `1000..2000`.
fn far_keys() -> KeyRange {
    KeyRange::new(RouteKey::from(1000), RouteKey::from(2000))
}

/// Counts the calls whose handler ran, then serves them as [`Shard`] does.
struct Counted {
    inner: Shard,
    ran: Arc<AtomicUsize>,
}

impl NamedService for Counted {
    const NAME: &'static str = "test.Shard";
}

impl Service for Counted {
    async fn call(&self, call: Call) -> Status {
        self.ran.fetch_add(1, Ordering::SeqCst);
        self.inner.call(call).await
    }
}

/// `n` slots routing by `router`, each slot's placement made by `place`;
/// `ran` counts the handlers that ran.
async fn cluster_with<P: Placement>(
    n: u32,
    place: impl Fn(SlotId) -> P + Send + Sync + 'static,
    router: fn(&RouteRequest<'_>) -> Route,
    ran: &Arc<AtomicUsize>,
) -> Cluster {
    let ran = ran.clone();
    let routing = Routing::Custom(Arc::new(move |slot: &SlotContext, server: Server| {
        let me = slot.id();
        server.route_by(place(me), router).add_service(Counted {
            inner: Shard { slot: me.get() },
            ran: ran.clone(),
        })
    }));
    Cluster::start(n, routing, plain).await
}

/// Checks `status` redirects its call to `target`.
/// A router, as the tests pass one.
type RouteFn = fn(&RouteRequest<'_>) -> Route;

#[track_caller]
fn assert_redirected(status: &Status, target: &RemoteTarget) {
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(
        RemoteTarget::from_status(status).as_ref(),
        Some(target),
        "{status:?}"
    );
}

/// `first`, then a request that never ends: the answer can't wait for it.
fn endless(first: Msg) -> impl Stream<Item = Msg> + Unpin {
    Box::pin(futures_util::stream::iter([first]).chain(futures_util::stream::pending()))
}

/// The call's status, within a time that a server waiting for the request
/// body would overrun.
async fn soon<T>(call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    rt::timeout(Duration::from_secs(10), call)
        .await
        .expect("answered without the rest of the request")
}

/// Calls each kind of method on `c` for `key`: in the `shard-id` header, or
/// only in the first message (`in_message`); every one ends with a status.
async fn every_kind(c: &Client<Channel>, key: u64, in_message: bool) -> Vec<Status> {
    let req = |message| {
        if in_message {
            Request::new(message)
        } else {
            keyed(message, key)
        }
    };
    let first = msg(key as i64);
    let codec = Codec::default;
    vec![
        soon(c.unary(req(first.clone()), "/test.Shard/Where", codec()))
            .await
            .unwrap_err(),
        soon(c.server_streaming(req(first.clone()), "/test.Shard/Ticks", codec()))
            .await
            .unwrap_err(),
        soon(c.client_streaming(
            req_stream(endless(first.clone()), key, in_message),
            "/test.Shard/Sum",
            codec(),
        ))
        .await
        .unwrap_err(),
        soon(c.streaming(
            req_stream(endless(first), key, in_message),
            "/test.Shard/Echo",
            codec(),
        ))
        .await
        .unwrap_err(),
    ]
}

/// A streaming request for `key`, as [`every_kind`] sends it.
fn req_stream<S>(input: S, key: u64, in_message: bool) -> Request<S> {
    if in_message {
        Request::new(input)
    } else {
        keyed(input, key)
    }
}

#[test]
fn a_key_another_server_owns_is_redirected_on_every_kind_of_call() {
    rt::test(|| async {
        let ran = Arc::new(AtomicUsize::new(0));
        let placement = RemotePlacement::new(2, OWNER, 3, far_keys());
        let target = placement.target().clone();
        let cluster = cluster_with(2, move |_| placement.clone(), shard_router, &ran).await;
        for accepting in 0..2 {
            let c = cluster.client(accepting);
            for key in [1000, 1500, 1999] {
                for status in every_kind(&c, key, false).await {
                    assert_redirected(&status, &target);
                }
            }
            // A client that says it follows redirects gets the same answer.
            let mut req = keyed(msg(0), 1500);
            let opt_in = "1".parse().unwrap();
            req.metadata_mut().insert("grpc-compio-redirect", opt_in);
            let err = c
                .unary(req, "/test.Shard/Where", Codec::default())
                .await
                .unwrap_err();
            assert_redirected(&err, &target);
            // Keys outside the range run here, as before.
            for key in [999, 2000] {
                where_is(&c, Some(key)).await.unwrap();
            }
            c.inner().close();
        }
        assert_eq!(ran.load(Ordering::SeqCst), 4, "only the local calls ran");
        cluster.stop().await;
    });
}

#[test]
fn a_call_routed_by_its_message_is_redirected_unexecuted() {
    rt::test(|| async {
        let ran = Arc::new(AtomicUsize::new(0));
        let placement = RemotePlacement::new(2, OWNER, 3, far_keys());
        let target = placement.target().clone();
        let cluster = cluster_with(2, move |_| placement.clone(), by_message, &ran).await;
        let c = cluster.client(0);
        // The server read the first message to route the call, and nothing
        // else: the streams never end, and the handler never runs.
        for status in every_kind(&c, 1234, true).await {
            assert_redirected(&status, &target);
        }
        let reply = c
            .unary(Request::new(msg(5)), "/test.Shard/Where", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 5);
        assert_eq!(ran.load(Ordering::SeqCst), 1, "only the local call ran");
        c.inner().close();
        cluster.stop().await;
    });
}

/// Slot 0 hands every call to slot 1, whose own view sends the call's key
/// to another server.
#[derive(Clone)]
enum View {
    Slot(SlotId),
    Remote(RemoteTarget),
}

impl Placement for View {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        match self {
            View::Slot(slot) => Lookup::Slot(*slot),
            View::Remote(target) => Lookup::Remote(target.clone()),
        }
    }
}

#[test]
fn the_slot_a_call_was_handed_to_redirects_it_too() {
    rt::test(|| async {
        let target = RemoteTarget::new(OWNER.parse().unwrap()).with_range(far_keys());
        let routers: [(RouteFn, bool); 2] = [(shard_router, false), (by_message, true)];
        for (router, in_message) in routers {
            let ran = Arc::new(AtomicUsize::new(0));
            let remote = target.clone();
            let place = move |me: SlotId| match me.get() {
                0 => View::Slot(SlotId::new(1)),
                _ => View::Remote(remote.clone()),
            };
            let cluster = cluster_with(2, place, router, &ran).await;
            let c = cluster.client(0);
            for status in every_kind(&c, 1500, in_message).await {
                assert_redirected(&status, &target);
            }
            assert_eq!(ran.load(Ordering::SeqCst), 0, "no handler ran");
            c.inner().close();
            cluster.stop().await;
        }
    });
}

#[test]
fn a_stale_range_gets_a_second_redirect_from_the_server_it_names() {
    rt::test(|| async {
        let (ran_a, ran_b) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        // B gave 1000..1500 to C since A last heard: it keeps 1500..2000.
        let moved = KeyRange::new(RouteKey::from(1000), RouteKey::from(1500));
        let on_b = RemotePlacement::new(2, "c.example:9000", 0, moved);
        let to_c = on_b.target().clone();
        let b = cluster_with(2, move |_| on_b.clone(), shard_router, &ran_b).await;
        // A still thinks B owns all of 1000..2000.
        let on_a = RemotePlacement::new(2, &b.addrs[1].to_string(), 1, far_keys());
        let to_b = on_a.target().clone();
        let a = cluster_with(2, move |_| on_a.clone(), shard_router, &ran_a).await;

        for key in [1200, 1700] {
            let err = where_is(&a.client(0), Some(key)).await.unwrap_err();
            assert_redirected(&err, &to_b);
            // Follow it, as a client that caches the range would.
            let followed = RemoteTarget::from_status(&err).unwrap();
            let addr = format!("http://{}", followed.addr());
            let at_b = Client::new(Endpoint::from_shared(addr).unwrap().connect_lazy());
            match where_is(&at_b, Some(key)).await {
                // B checks the key itself: the stale part of the range is
                // redirected again, never served by the wrong server.
                Err(err) => {
                    assert!(key < 1500, "{err:?}");
                    assert_redirected(&err, &to_c);
                }
                Ok(_) => assert!(key >= 1500, "B kept 1500..2000"),
            }
            at_b.inner().close();
        }
        assert_eq!(ran_a.load(Ordering::SeqCst), 0, "A ran nothing");
        assert_eq!(ran_b.load(Ordering::SeqCst), 1, "B ran the key it kept");
        a.stop().await;
        b.stop().await;
    });
}
