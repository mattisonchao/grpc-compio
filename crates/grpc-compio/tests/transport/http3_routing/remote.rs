//! Keys another server owns (`Lookup::Remote`) over HTTP/3: the call ends
//! `UNAVAILABLE` with the redirect trailers, its handler never run, on every
//! kind of call, after `Route::ReadMessage`, and from a slot the call was
//! handed to.

use futures_util::Stream;
use grpc_compio::Code;
use grpc_compio::routing::{KeyRange, Lookup, RemoteTarget, RouteKey};

use super::by_message::{by_message, valued};
use super::*;

/// Where the far keys live.
fn target() -> RemoteTarget {
    let range = KeyRange::new(RouteKey::from(1000), RouteKey::from(2000));
    RemoteTarget::new("owner.example:7000".parse().unwrap())
        .with_slot(SlotId::new(2))
        .with_range(range)
}

/// Keys in [`target`]'s range live there; slot `hands_off`, if any, hands
/// every other call to slot 1, and the rest by hash over `n` slots.
#[derive(Clone)]
struct Far {
    me: SlotId,
    n: u32,
    hands_off: Option<SlotId>,
}

impl Placement for Far {
    fn lookup(&self, key: RouteKey) -> Lookup {
        if Some(self.me) == self.hands_off {
            return Lookup::Slot(SlotId::new(1));
        }
        let remote = target().range().is_some_and(|range| range.contains(key));
        if remote {
            Lookup::Remote(target())
        } else {
            HashPlacement::new(self.n).lookup(key)
        }
    }
}

async fn far_cluster(
    n: u32,
    router: fn(&RouteRequest<'_>) -> Route,
    hands_off: Option<SlotId>,
) -> Cluster {
    let place = move |me| Far { me, n, hands_off };
    Cluster::start_placed(n, 0, router, |server| server, place).await
}

/// A router, as the tests pass one.
type RouteFn = fn(&RouteRequest<'_>) -> Route;

#[track_caller]
fn assert_redirected(result: Result<impl Sized, Status>) {
    let Err(status) = result else {
        panic!("the call ran");
    };
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(RemoteTarget::from_status(&status), Some(target()));
}

/// `first`, then a request that never ends.
fn endless(first: Msg) -> impl Stream<Item = Msg> + Unpin {
    Box::pin(futures_util::stream::iter([first]).chain(futures_util::stream::pending()))
}

/// A request for `key`: in the `shard-id` header, or only in its first
/// message (`in_message`).
fn req<T>(message: T, key: u64, in_message: bool) -> Request<T> {
    if in_message {
        Request::new(message)
    } else {
        keyed(message, key)
    }
}

/// Every kind of call for `key` on `c` is redirected, without the rest of
/// its request.
async fn every_kind_redirected(c: &Client<Channel>, key: u64, in_message: bool) {
    let first = || valued(key as i64);
    let calls = async {
        let unary = c.unary(
            req(first(), key, in_message),
            "/test.Shard/Where",
            Codec::default(),
        );
        assert_redirected(unary.await);
        let path = "/test.Shard/Echo";
        let server_streaming =
            c.server_streaming(req(first(), key, in_message), path, Codec::default());
        assert_redirected(server_streaming.await);
        let input = req(endless(first()), key, in_message);
        assert_redirected(
            c.client_streaming(input, "/test.Shard/Sum", Codec::default())
                .await,
        );
        let input = req(endless(first()), key, in_message);
        assert_redirected(c.streaming(input, path, Codec::default()).await);
    };
    rt::timeout(Duration::from_secs(10), calls)
        .await
        .expect("answered without the rest of the request");
}

#[test]
fn http3_calls_for_another_servers_keys_are_redirected_unrun() {
    rt::test(|| async {
        let n = 2;
        let cluster = far_cluster(n, shard_router, None).await;
        for accepting in 0..n {
            let c = cluster.client(accepting);
            every_kind_redirected(&c, 1500, false).await;
            c.inner().close();
        }
        assert_eq!(cluster.started.lock().unwrap().len(), 0, "no call started");
        cluster.stop().await;
    });
}

#[test]
fn http3_calls_routed_by_their_message_are_redirected_unrun() {
    rt::test(|| async {
        let cluster = far_cluster(2, by_message, None).await;
        let c = cluster.client(0);
        every_kind_redirected(&c, 1999, true).await;
        assert_eq!(cluster.started.lock().unwrap().len(), 0, "no call started");
        // A key this server owns runs, as before.
        let reply = c
            .unary(
                Request::new(valued(7)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 7);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn http3_calls_relayed_to_an_owner_slot_are_redirected_there() {
    rt::test(|| async {
        let routers: [(RouteFn, bool); 2] = [(shard_router, false), (by_message, true)];
        for (router, in_message) in routers {
            let cluster = far_cluster(2, router, Some(SlotId::new(0))).await;
            let c = cluster.client(0);
            every_kind_redirected(&c, 1000, in_message).await;
            assert_eq!(cluster.started.lock().unwrap().len(), 0, "no call started");
            c.inner().close();
            cluster.stop().await;
        }
    });
}
