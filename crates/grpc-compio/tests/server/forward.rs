//! Forwarding calls whose key another server owns (`Server::remote_calls`):
//! a front server whose placement answers `Lookup::Remote` passes each call
//! to the owner server over the network, unread, and relays the answer, for
//! clients that can't follow a redirect.

use crate::common::placements::shard_router;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Lookup, Placement, RemoteTarget, RouteKey, SlotId};
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, NamedService, RemoteCalls, Server, Service, Slot, SlotHandle,
};
use grpc_compio::{Code, Request, Response, Status};

mod ends;

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Msg {
    #[prost(string, tag = "1")]
    pub(super) text: String,
    #[prost(int64, tag = "2")]
    pub(super) value: i64,
    #[prost(bytes = "vec", tag = "3")]
    pub(super) pad: Vec<u8>,
}

pub(super) type Codec = ProstCodec<Msg, Msg>;

pub(super) fn text(text: &str) -> Msg {
    Msg {
        text: text.into(),
        ..Msg::default()
    }
}

/// What the owner's handlers saw.
#[derive(Default)]
pub(super) struct Seen {
    /// Handlers of `Hold` and `Endless` that started, and that were dropped.
    pub(super) started: AtomicUsize,
    pub(super) gone: AtomicUsize,
    /// The time left until the deadline of the last `Hold` call, on arrival.
    pub(super) left: Mutex<Option<Duration>>,
}

impl Seen {
    /// Waits up to 10 s for `n` handlers to have reached `counter`.
    pub(super) async fn reach(counter: &AtomicUsize, n: usize) {
        for _ in 0..1000 {
            if counter.load(Ordering::SeqCst) >= n {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("{} handlers, not {n}", counter.load(Ordering::SeqCst));
    }
}

struct Guard(Arc<Seen>);

impl Guard {
    fn new(seen: &Arc<Seen>) -> Self {
        seen.started.fetch_add(1, Ordering::SeqCst);
        Guard(seen.clone())
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.gone.fetch_add(1, Ordering::SeqCst);
    }
}

/// The service, answering as `who`:
/// - `Echo`: the request's text after `who:`, with response headers saying
///   whether the call came forwarded and the `x-user` it carried;
/// - `Count`: how many messages, and bytes of padding, a client stream sent;
/// - `Repeat`: `value` messages of the request's padding;
/// - `Chat`: echoes each message of a bidirectional stream;
/// - `Fail`: `FAILED_PRECONDITION` with an `x-why` trailer;
/// - `Hold`: never answers;
/// - `Endless`: streams messages without end.
pub(super) struct Svc {
    pub(super) who: &'static str,
    pub(super) seen: Arc<Seen>,
}

impl NamedService for Svc {
    const NAME: &'static str = "fw.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let (who, seen) = (self.who, self.seen.clone());
        let mut grpc = Grpc::new(Codec::default());
        let forwarded = call.headers().contains_key("grpc-compio-forwarded");
        let user = call.headers().get("x-user").cloned();
        let left = call
            .deadline()
            .map(|at| at.saturating_duration_since(rt::now()));
        match call.path() {
            "/fw.Svc/Echo" => {
                grpc.unary(call, move |req: Request<Msg>| async move {
                    let mut reply =
                        Response::new(text(&format!("{who}:{}", req.into_inner().text)));
                    let metadata = reply.metadata_mut();
                    metadata.insert("x-forwarded", forwarded.to_string().parse().unwrap());
                    if let Some(user) = user {
                        metadata.insert("x-user", user.to_str().unwrap().parse().unwrap());
                    }
                    Ok(reply)
                })
                .await
            }
            "/fw.Svc/Count" => {
                grpc.client_streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let mut messages = req.into_inner();
                    let (mut n, mut bytes) = (0, 0);
                    while let Some(msg) = messages.message().await? {
                        n += 1;
                        bytes += msg.pad.len() as i64;
                    }
                    Ok(Response::new(Msg {
                        text: format!("{who}:{n}"),
                        value: bytes,
                        pad: Vec::new(),
                    }))
                })
                .await
            }
            "/fw.Svc/Repeat" => {
                grpc.server_streaming(call, move |req: Request<Msg>| async move {
                    let msg = req.into_inner();
                    let all = (0..msg.value).map(move |i| {
                        Ok(Msg {
                            text: who.into(),
                            value: i,
                            pad: msg.pad.clone(),
                        })
                    });
                    Ok(Response::new(Box::pin(stream::iter(all))))
                })
                .await
            }
            "/fw.Svc/Chat" => {
                grpc.streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let echoed = req
                        .into_inner()
                        .map(move |msg| msg.map(|msg| text(&format!("{who}:{}", msg.text))));
                    Ok(Response::new(Box::pin(echoed)))
                })
                .await
            }
            "/fw.Svc/Fail" => {
                let mut trailers = MetadataMap::new();
                trailers.insert("x-why", "because".parse().unwrap());
                Status::with_metadata(Code::FailedPrecondition, format!("{who} says no"), trailers)
            }
            "/fw.Svc/Hold" => {
                grpc.unary(call, move |_req: Request<Msg>| async move {
                    let _guard = Guard::new(&seen);
                    *seen.left.lock().unwrap() = left;
                    std::future::pending::<Result<Response<Msg>, Status>>().await
                })
                .await
            }
            "/fw.Svc/Endless" => {
                grpc.server_streaming(call, move |_req: Request<Msg>| async move {
                    let guard = Guard::new(&seen);
                    let all = stream::unfold((guard, 0), move |(guard, i)| async move {
                        rt::sleep(Duration::from_millis(5)).await;
                        Some((
                            Ok(Msg {
                                text: who.into(),
                                value: i,
                                pad: Vec::new(),
                            }),
                            (guard, i + 1),
                        ))
                    });
                    Ok(Response::new(Box::pin(all)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Sends every key to `to`, or keeps it here without.
#[derive(Clone)]
pub(super) struct To(pub(super) Option<RemoteTarget>);

impl Placement for To {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        match &self.0 {
            Some(target) => Lookup::Remote(target.clone()),
            None => Lookup::Here,
        }
    }
}

/// The target for the server serving on `addr`'s slot 0.
pub(super) fn target(addr: std::net::SocketAddr) -> RemoteTarget {
    RemoteTarget::new(addr.to_string().parse().unwrap()).with_slot(SlotId::new(0))
}

/// One slot serving `Svc` as `who`, with `to`'s placement, and the server
/// `tune` makes of the builder.
pub(super) async fn serve(
    who: &'static str,
    to: To,
    seen: &Arc<Seen>,
    tune: impl Fn(Server) -> Server + Send + Sync + 'static,
) -> SlotHandle {
    let seen = seen.clone();
    let handle = Slot::new(who)
        .add_server(move |_slot| {
            let server = Server::builder()
                .listen("127.0.0.1:0".parse().unwrap())
                .route_by(to.clone(), shard_router);
            tune(server).add_service(Svc {
                who,
                seen: seen.clone(),
            })
        })
        .serve();
    handle.ready().await.unwrap();
    handle
}

/// An owner server that serves every key, and a front server that sends
/// them all to it, as `mode` says.
pub(super) async fn pair(
    mode: RemoteCalls,
    seen: &Arc<Seen>,
) -> (SlotHandle, SlotHandle, Client<grpc_compio::client::Channel>) {
    let owner = serve("owner", To(None), seen, |server| server).await;
    let to = To(Some(target(owner.local_addrs()[0])));
    let front = serve("front", to, seen, move |server| server.remote_calls(mode)).await;
    let client = client_of(&front);
    (owner, front, client)
}

pub(super) fn client_of(handle: &SlotHandle) -> Client<grpc_compio::client::Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{}", handle.local_addrs()[0])).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// `message` with a key, so the router asks the placement.
pub(super) fn keyed<T>(message: T) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut().insert("shard-id", "7".parse().unwrap());
    req
}

/// As [`keyed`], from a client that follows redirects.
pub(super) fn opted_in<T>(message: T) -> Request<T> {
    let mut req = keyed(message);
    req.metadata_mut()
        .insert("grpc-compio-redirect", "1".parse().unwrap());
    req
}

pub(super) async fn stop(handles: impl IntoIterator<Item = SlotHandle>) {
    for handle in handles {
        handle.shutdown();
        handle.await.unwrap();
    }
}

/// Each call kind goes through a forwarding server intact: messages large
/// and small, both ways, metadata, response headers and trailers, with no
/// owner-slot hint from the owner.
#[test]
fn every_call_kind_is_forwarded() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        let (owner, front, client) = pair(RemoteCalls::Forward, &seen).await;

        let mut req = keyed(text("hi"));
        req.metadata_mut().insert("x-user", "ann".parse().unwrap());
        let reply = client
            .unary(req, "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.metadata().get("x-forwarded").unwrap(), "true");
        assert_eq!(reply.metadata().get("x-user").unwrap(), "ann");
        assert!(reply.metadata().get("compio-owner-slot").is_none());
        assert_eq!(reply.into_inner().text, "owner:hi");

        // Past several HTTP/2 windows each way.
        let big = vec![7u8; 200 * 1024];
        let messages = (0..6).map(|_| Msg {
            pad: big.clone(),
            ..Msg::default()
        });
        let counted = client
            .client_streaming(
                keyed(stream::iter(messages)),
                "/fw.Svc/Count",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (counted.text.as_str(), counted.value),
            ("owner:6", 6 * 200 * 1024)
        );

        let ask = Msg {
            value: 6,
            pad: big.clone(),
            ..Msg::default()
        };
        let mut repeated = client
            .server_streaming(keyed(ask), "/fw.Svc/Repeat", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut n = 0;
        while let Some(msg) = repeated.message().await.unwrap() {
            assert_eq!((msg.value, msg.pad.len()), (n, big.len()));
            n += 1;
        }
        assert_eq!(n, 6);

        let said = stream::iter(["a", "b", "c"].map(text));
        let mut chat = client
            .streaming(keyed(said), "/fw.Svc/Chat", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut heard = Vec::new();
        while let Some(msg) = chat.message().await.unwrap() {
            heard.push(msg.text);
        }
        assert_eq!(heard, ["owner:a", "owner:b", "owner:c"]);

        let failed = client
            .unary(keyed(text("x")), "/fw.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(failed.code(), Code::FailedPrecondition);
        assert_eq!(failed.message(), "owner says no");
        assert_eq!(failed.metadata().get("x-why").unwrap(), "because");

        client.inner().close();
        stop([front, owner]).await;
    });
}

/// `Auto` forwards the calls of clients that don't follow redirects and
/// redirects the others; `Redirect`, and no setting, redirect all.
#[test]
fn auto_forwards_unless_the_client_follows_redirects() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        for mode in [RemoteCalls::Auto, RemoteCalls::Redirect] {
            let (owner, front, client) = pair(mode, &seen).await;
            let echo = |req| client.unary(req, "/fw.Svc/Echo", Codec::default());
            let plain = echo(keyed(text("p"))).await;
            match mode {
                RemoteCalls::Auto => assert_eq!(plain.unwrap().into_inner().text, "owner:p"),
                _ => assert_eq!(plain.unwrap_err().code(), Code::Unavailable),
            }
            let status = echo(opted_in(text("o"))).await.unwrap_err();
            let to = RemoteTarget::from_status(&status).expect("a redirect");
            assert_eq!(to.addr().as_str(), owner.local_addrs()[0].to_string());
            assert_eq!(to.slot(), Some(SlotId::new(0)));
            client.inner().close();
            stop([front, owner]).await;
        }
        // Without the setting, as before: a redirect for every client.
        let owner = serve("owner", To(None), &seen, |server| server).await;
        let to = To(Some(target(owner.local_addrs()[0])));
        let front = serve("front", to, &seen, |server| server).await;
        let client = client_of(&front);
        let status = client
            .unary(keyed(text("p")), "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert!(RemoteTarget::from_status(&status).is_some(), "{status:?}");
        client.inner().close();
        stop([front, owner]).await;
    });
}

/// A forwarded call is never forwarded again: a server that doesn't own
/// its key either redirects it, and the redirect reaches the client as the
/// owner sent it. A call that says it was forwarded already is redirected
/// at once.
#[test]
fn a_forwarded_call_is_never_forwarded_again() {
    rt::test(|| async move {
        let seen = Arc::new(Seen::default());
        // `far` forwards too, and thinks `elsewhere` owns every key.
        let elsewhere = target("127.0.0.1:9".parse().unwrap());
        let far = serve("far", To(Some(elsewhere)), &seen, |server| {
            server.remote_calls(RemoteCalls::Forward)
        })
        .await;
        let to = To(Some(target(far.local_addrs()[0])));
        let front = serve("front", to, &seen, |server| {
            server.remote_calls(RemoteCalls::Forward)
        })
        .await;
        let client = client_of(&front);
        let status = client
            .unary(keyed(text("x")), "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("forwarded here"), "{status:?}");
        let to = RemoteTarget::from_status(&status).expect("the far server's redirect");
        assert_eq!(to.addr().as_str(), "127.0.0.1:9");

        let mut marked = keyed(text("x"));
        marked
            .metadata_mut()
            .insert("grpc-compio-forwarded", "1".parse().unwrap());
        let status = client
            .unary(marked, "/fw.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        let to = RemoteTarget::from_status(&status).expect("the front's own redirect");
        assert_eq!(to.addr().as_str(), far.local_addrs()[0].to_string());
        client.inner().close();
        stop([front, far]).await;
    });
}
