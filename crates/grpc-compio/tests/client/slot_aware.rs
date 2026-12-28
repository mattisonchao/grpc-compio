//! `SlotAwareChannel`: it runs its router on each call, and learns which
//! server slot owns each key from the `compio-owner-slot` response header
//! (in the response headers, or in a Trailers-Only response; never in
//! trailers that follow headers).
//!
//! The test server here names whatever slot the request asks for, so each
//! rule of the client can be checked on its own. It doesn't understand
//! `CONNECT slot-K`, so the channel's steered dials fail and every call
//! stays on the ordinary connection; steering itself is tested in
//! `steering.rs`.

use crate::common;

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the hint the request asks for (`answer-hint`), where the
/// method says: `Unary` in its response headers, `Fail` in a Trailers-Only
/// error, `Trailers` only in its trailers, `Stream` in the headers of a
/// stream of three messages.
struct Hinter;

impl NamedService for Hinter {
    const NAME: &'static str = "test.Hint";
}

fn hint_of(metadata: &MetadataMap) -> MetadataMap {
    let mut out = MetadataMap::new();
    add_hint(metadata, &mut out);
    out
}

/// Copies the hint the request asks for into `to`.
fn add_hint(from: &MetadataMap, to: &mut MetadataMap) {
    if let Some(hint) = from.get("answer-hint") {
        to.insert("compio-owner-slot", hint.clone());
    }
}

impl Service for Hinter {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Hint/Unary" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let mut resp = Response::new(Msg::default());
                    add_hint(req.metadata(), resp.metadata_mut());
                    resp.get_mut().value = req.into_inner().value;
                    Ok(resp)
                })
                .await
            }
            "/test.Hint/Fail" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let hint = hint_of(req.metadata());
                    Err::<Response<Msg>, _>(Status::with_metadata(Code::NotFound, "no", hint))
                })
                .await
            }
            "/test.Hint/Trailers" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let hint = hint_of(req.metadata());
                    let mut resp = Response::new(req.into_inner());
                    resp.set_trailers(hint);
                    Ok(resp)
                })
                .await
            }
            "/test.Hint/Stream" => {
                grpc.server_streaming(call, |req: Request<Msg>| async move {
                    let messages =
                        futures_util::stream::iter((0..3).map(|value| Ok(Msg { value })));
                    let mut resp = Response::new(Box::pin(messages));
                    add_hint(req.metadata(), resp.metadata_mut());
                    Ok(resp)
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// The client's router: the key is the `shard-id` header.
fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match metadata
        .get("shard-id")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
    {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Here,
    }
}

fn channel(server: &common::Running) -> SlotAwareChannel {
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
    SlotAwareChannel::new(endpoint).route_by(by_shard)
}

/// A request for `shard` (if any) asking the server to hint `hint` (if
/// any).
fn ask(shard: Option<u64>, hint: Option<&str>) -> Request<Msg> {
    let mut req = Request::new(Msg { value: 1 });
    if let Some(shard) = shard {
        req.metadata_mut()
            .insert("shard-id", shard.to_string().parse().unwrap());
    }
    if let Some(hint) = hint {
        req.metadata_mut()
            .insert("answer-hint", hint.parse().unwrap());
    }
    req
}

async fn unary(c: &Client<SlotAwareChannel>, shard: Option<u64>, hint: Option<&str>) {
    c.unary(ask(shard, hint), "/test.Hint/Unary", Codec::default())
        .await
        .unwrap();
}

fn key(shard: u64) -> RouteKey {
    RouteKey::from(shard)
}

fn slot(c: u32) -> Option<SlotId> {
    Some(SlotId::new(c))
}

#[test]
fn learns_the_owner_slot_from_response_headers() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        assert_eq!(channel.cached_slot(key(7)), None);
        unary(&c, Some(7), Some("3")).await;
        assert_eq!(channel.cached_slot(key(7)), slot(3));
        // A call without a hint changes nothing.
        unary(&c, Some(7), None).await;
        assert_eq!(channel.cached_slot(key(7)), slot(3));
        // The newest hint wins, whatever its value.
        unary(&c, Some(7), Some("1")).await;
        assert_eq!(channel.cached_slot(key(7)), slot(1));
        unary(&c, Some(7), Some("5")).await;
        assert_eq!(channel.cached_slot(key(7)), slot(5));
        // Other keys are learned on their own.
        unary(&c, Some(8), Some("0")).await;
        assert_eq!(channel.cached_slot(key(8)), slot(0));
        assert_eq!(channel.cached_slot(key(7)), slot(5));
        // Clones share what was learned.
        assert_eq!(channel.clone().cached_slot(key(8)), slot(0));
        drop(c);
        channel.shutdown();
        server.shutdown().await;
    });
}

#[test]
fn bad_hints_are_ignored_and_never_fail_a_call() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        unary(&c, Some(1), Some("2")).await;
        for bad in ["x", "-1", "1.5", "0x2", "99999999999", " "] {
            unary(&c, Some(1), Some(bad)).await;
            assert_eq!(channel.cached_slot(key(1)), slot(2), "{bad:?}");
        }
        drop(c);
        channel.shutdown();
        server.shutdown().await;
    });
}

#[test]
fn calls_without_a_key_learn_nothing() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        // The router says Here: no key.
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        unary(&c, None, Some("3")).await;
        assert_eq!(channel.cached_slot(key(0)), None);
        // No router at all: a plain channel.
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let plain = SlotAwareChannel::new(endpoint);
        let p = Client::new(plain.clone());
        p.unary(
            ask(Some(4), Some("3")),
            "/test.Hint/Unary",
            Codec::default(),
        )
        .await
        .unwrap();
        assert_eq!(plain.cached_slot(key(4)), None);
        drop((c, p));
        channel.shutdown();
        plain.shutdown();
        server.shutdown().await;
    });
}

#[test]
fn learns_from_a_trailers_only_error() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        let err = c
            .unary(ask(Some(9), Some("4")), "/test.Hint/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert_eq!(channel.cached_slot(key(9)), slot(4));
        drop(c);
        channel.shutdown();
        server.shutdown().await;
    });
}

#[test]
fn a_hint_in_trailers_after_headers_is_not_read() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        let reply = c
            .unary(
                ask(Some(2), Some("6")),
                "/test.Hint/Trailers",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1);
        assert_eq!(channel.cached_slot(key(2)), None);
        drop(c);
        channel.shutdown();
        server.shutdown().await;
    });
}

#[test]
fn a_stream_is_learned_from_its_first_headers() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        let mut stream = c
            .server_streaming(
                ask(Some(3), Some("2")),
                "/test.Hint/Stream",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        // Known once the response's headers are in, before the stream ends.
        assert_eq!(stream.message().await.unwrap().unwrap().value, 0);
        assert_eq!(channel.cached_slot(key(3)), slot(2));
        let rest: Vec<_> = (&mut stream).collect().await;
        assert_eq!(rest.len(), 2);
        drop((stream, c));
        channel.shutdown();
        server.shutdown().await;
    });
}

#[test]
fn hint_memory_bounds_the_cache() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        // 128 bytes a key: room for two, not three.
        let channel = channel(&server).hint_memory(2 * 128 + 127);
        let c = Client::new(channel.clone());
        unary(&c, Some(1), Some("1")).await;
        unary(&c, Some(2), Some("2")).await;
        // A call for key 1 reads its hint: key 2 is now the least recently
        // used.
        unary(&c, Some(1), None).await;
        unary(&c, Some(3), Some("3")).await;
        assert_eq!(channel.cached_slot(key(1)), slot(1));
        assert_eq!(channel.cached_slot(key(2)), None);
        assert_eq!(channel.cached_slot(key(3)), slot(3));
        // Less than one key's worth: none at all.
        let none = self::channel(&server).hint_memory(127);
        let n = Client::new(none.clone());
        unary(&n, Some(1), Some("1")).await;
        assert_eq!(none.cached_slot(key(1)), None);
        drop((c, n));
        channel.shutdown();
        none.shutdown();
        server.shutdown().await;
    });
}

/// Counts the calls it opens and, with a hook, the responses they read.
#[derive(Default)]
struct Counting {
    opened: Rc<Cell<u32>>,
    read: Rc<Cell<u32>>,
}

struct CountReads(Rc<Cell<u32>>);

impl grpc_compio::service::CallHook for CountReads {
    fn on_response(&self, message: bytes::Bytes) -> Result<bytes::Bytes, Status> {
        self.0.set(self.0.get() + 1);
        Ok(message)
    }
}

impl grpc_compio::service::ClientInterceptor for Counting {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: grpc_compio::service::ClientNext<'_>,
    ) -> Result<grpc_compio::client::ClientStream, Status> {
        self.opened.set(self.opened.get() + 1);
        let stream = next.run(path, request).await?;
        stream.hook(CountReads(self.read.clone()));
        Ok(stream)
    }
}

/// An intercepted slot-aware channel runs its interceptors once per call, and
/// still learns the hints.
#[test]
fn interceptors_wrap_slot_aware_calls() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let counting = Counting::default();
        let (opened, read) = (counting.opened.clone(), counting.read.clone());
        let channel = channel(&server).interceptor(counting);
        let c = Client::new(channel.clone());
        for shard in 0..8 {
            unary(&c, Some(shard), Some(&(shard % 3).to_string())).await;
        }
        assert_eq!(opened.get(), 8);
        assert_eq!(read.get(), 8);
        for shard in 0..8 {
            assert_eq!(channel.cached_slot(key(shard)), slot((shard % 3) as u32));
        }
        drop(c);
        channel.shutdown();
        server.shutdown().await;
    });
}

/// `shutdown` ends the channel for good: calls through any clone fail
/// `Cancelled` from then on.
#[test]
fn shutdown_cancels_later_calls() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let channel = channel(&server);
        let c = Client::new(channel.clone());
        unary(&c, Some(1), Some("1")).await;
        channel.shutdown();
        let err = c
            .unary(ask(Some(1), None), "/test.Hint/Unary", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
        // What it learned stays readable.
        assert_eq!(channel.cached_slot(key(1)), slot(1));
        drop(c);
        server.shutdown().await;
    });
}

/// The order in which `shutdown` ends the calls in flight on a channel's
/// steered connections: one call per slot of `keys`, each held at the
/// server, ends `Cancelled` as its connection is shut down.
async fn shutdown_order(keys: &[u64]) -> Vec<u64> {
    use crate::steering::{Front, call, channel as steering_channel, plain, until_steered};
    let front = Front::start(5, plain, &[]).await;
    let channel = steering_channel(&front, 1);
    let c = Client::new(channel.clone());
    for &key in keys {
        call(&c, key, 0).await.unwrap();
        until_steered(&c, key).await;
    }
    let ended = Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut held = Vec::new();
    for &key in keys {
        let (c, ended) = (c.clone(), ended.clone());
        held.push(rt::spawn(async move {
            let status = call(&c, key, 60_000).await.unwrap_err();
            assert_eq!(status.code(), Code::Cancelled, "{status:?}");
            ended.borrow_mut().push(key);
        }));
    }
    // Every call reaches its slot's server before the shutdown.
    rt::timeout(Duration::from_secs(10), async {
        while keys.iter().any(|&key| front.open(key as u32) == 0) {
            rt::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("every call is in flight");
    rt::sleep(Duration::from_millis(100)).await;
    channel.shutdown();
    for call in held {
        call.await.unwrap();
    }
    front.stop().await;
    ended.take()
}

/// `shutdown` shuts the steered connections down in the order of their
/// slots, the same on every channel and every run (a deterministic
/// simulation must not depend on a hash map's order).
#[test]
fn shutdown_closes_steered_connections_in_slot_order() {
    rt::test(|| async {
        let keys = [3, 1, 4, 2];
        let first = shutdown_order(&keys).await;
        let second = shutdown_order(&keys).await;
        assert_eq!(first, second, "the same order on every channel");
        assert_eq!(first, [1, 2, 3, 4], "in slot order");
    });
}

#[test]
fn a_router_that_reads_the_message_sees_a_unary_calls_message() {
    rt::test(|| async {
        let server = common::start(Hinter, Server::builder()).await;
        let seen: Rc<std::cell::RefCell<Vec<Option<Vec<u8>>>>> = Rc::default();
        let asked = seen.clone();
        // A router that needs the message, and still finds no key in it.
        let router = move |req: &RouteRequest<'_>| {
            asked.borrow_mut().push(req.message().map(<[u8]>::to_vec));
            Route::ReadMessage
        };
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let channel = SlotAwareChannel::new(endpoint).route_by(router);
        let c = Client::new(channel.clone());
        // Asked first without the message, then with it, as a server asks.
        // A router that wants the message again finds no key: the call goes
        // on the ordinary connection and succeeds, and the hint it gets back
        // teaches nothing.
        let reply = c
            .unary(ask(None, Some("3")), "/test.Hint/Unary", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1);
        let message = prost::Message::encode_to_vec(&Msg { value: 1 });
        assert_eq!(*seen.borrow(), [None, Some(message)]);
        assert_eq!(channel.cached_slot(key(0)), None);
        drop(c);
        channel.shutdown();
        server.shutdown().await;
    });
}
