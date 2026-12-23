//! `Server::authenticate` over HTTP/3: the check runs before a call is
//! routed or any of its body is read, and who it found reaches the handler
//! on another slot.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Lookup, Placement, RouteKey, RouteRequest};
use grpc_compio::server::{
    Authenticate, Call, Grpc, NamedService, RequestHead, Server, Service, Slots, SlotsHandle,
};
use grpc_compio::{Code, Request, Response, Status, rt};

use crate::certs;
use crate::common::placements::{HashPlacement, shard_router};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

#[derive(Clone)]
struct User(String);

#[derive(Default)]
struct Seen {
    checked: AtomicUsize,
    dropped: AtomicUsize,
    /// Calls routed or handled.
    further: AtomicUsize,
    placed: AtomicUsize,
    go: AtomicBool,
}

struct Dropped<'a>(&'a AtomicUsize);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct ByHeader(Arc<Seen>);

impl Authenticate for ByHeader {
    async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
        self.0.checked.fetch_add(1, Ordering::SeqCst);
        let _dropped = Dropped(&self.0.dropped);
        if request.headers().contains_key("x-wait") {
            while !self.0.go.load(Ordering::SeqCst) {
                rt::sleep(Duration::from_millis(1)).await;
            }
        }
        let user = request.headers().get("x-user");
        let user = user.ok_or_else(|| Status::unauthenticated("who are you?"))?;
        let user = User(user.to_str().unwrap().to_owned());
        request.extensions_mut().insert(user);
        Ok(())
    }
}

struct Shard(u32, Arc<Seen>);

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        self.1.further.fetch_add(1, Ordering::SeqCst);
        let slot = self.0;
        let answer = move |req: Request<Msg>| async move {
            let user = &req.extensions().get::<User>().expect("checked").0;
            Ok(Response::new(Msg {
                text: format!("{user} on {slot}"),
            }))
        };
        Grpc::new(Codec::default()).unary(call, answer).await
    }
}

#[derive(Clone)]
struct Counting(HashPlacement, Arc<Seen>);

impl Placement for Counting {
    fn lookup(&self, key: RouteKey) -> Lookup {
        self.1.placed.fetch_add(1, Ordering::SeqCst);
        self.0.lookup(key)
    }
}

const WINDOW: u32 = 64 * 1024;

/// Two slots on one port, and a client.
async fn start() -> (SlotsHandle, Client<Channel>, Arc<Seen>) {
    let pki = certs::Pki::new();
    let (tls, seen) = (pki.server(), Arc::<Seen>::default());
    let of_slots = seen.clone();
    let slots = Slots::new("h3", 2)
        .add_server(move |slot| {
            let seen = of_slots.clone();
            let routed = seen.clone();
            Server::builder()
                .listen("127.0.0.1:0".parse().unwrap())
                .http3(true)
                .tls_config(tls.clone())
                .unwrap()
                .initial_stream_window_size(WINDOW)
                .authenticate(ByHeader(seen.clone()))
                .route_by(
                    Counting(HashPlacement::new(2), seen.clone()),
                    move |req: &RouteRequest| {
                        routed.further.fetch_add(1, Ordering::SeqCst);
                        shard_router(req)
                    },
                )
                .add_service(Shard(slot.id().get(), seen))
        })
        .serve();
    slots.ready().await.unwrap();
    let endpoint = Endpoint::from_shared(format!("https://{}", slots.local_addrs()[0]))
        .unwrap()
        .http3(true)
        .tls_config(pki.client())
        .unwrap();
    (slots, Client::new(endpoint.connect_lazy()), seen)
}

fn with<T>(message: T, owner: u32, headers: &[&'static str]) -> Request<T> {
    let mut req = Request::new(message);
    let key = HashPlacement::new(2).key_on(owner).to_string();
    req.metadata_mut().insert("shard-id", key.parse().unwrap());
    for name in headers {
        req.metadata_mut().insert(*name, "ann".parse().unwrap());
    }
    req
}

async fn reaches(count: &AtomicUsize, wanted: usize) {
    let there = async {
        while count.load(Ordering::SeqCst) < wanted {
            rt::sleep(Duration::from_millis(1)).await;
        }
    };
    let there = rt::timeout(Duration::from_secs(10), there).await;
    there.expect("it gets there");
}

const ASK: &str = "/test.Shard/Ask";

#[test]
fn http3_calls_are_checked_before_they_are_routed() {
    rt::test(|| async {
        let (slots, client, seen) = start().await;
        // One of the two is on another slot than the connection.
        for owner in 0..2 {
            let ask = with(Msg::default(), owner, &["x-user"]);
            let reply = client.unary(ask, ASK, Codec::default()).await.unwrap();
            assert_eq!(reply.into_inner().text, format!("ann on {owner}"));
        }

        let refused = client.unary(with(Msg::default(), 0, &[]), ASK, Codec::default());
        let refused = refused.await.unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated);
        assert_eq!(refused.message(), "who are you?");

        // While a check waits, the client sends no more than a window, and
        // other calls on the connection go on.
        let pulled = Arc::new(AtomicUsize::new(0));
        let counts = pulled.clone();
        let endless = futures_util::stream::repeat_with(move || {
            counts.fetch_add(1, Ordering::SeqCst);
            Msg {
                text: "x".repeat(16 * 1024),
            }
        });
        let slow = {
            let client = client.clone();
            let ask = with(endless, 0, &["x-wait"]);
            rt::spawn(async move { client.client_streaming(ask, ASK, Codec::default()).await })
        };
        reaches(&seen.checked, 4).await;
        rt::sleep(Duration::from_millis(200)).await;
        let stalled = pulled.load(Ordering::SeqCst);
        assert!(
            stalled < 64,
            "{stalled} messages of 16 KiB: the body is read"
        );
        let ask = with(Msg::default(), 1, &["x-user"]);
        client.unary(ask, ASK, Codec::default()).await.unwrap();
        assert_eq!(pulled.load(Ordering::SeqCst), stalled);
        seen.go.store(true, Ordering::SeqCst);
        assert_eq!(
            slow.await.unwrap().unwrap_err().code(),
            Code::Unauthenticated
        );
        // Only the three calls let through were routed, and handled.
        assert_eq!(seen.further.load(Ordering::SeqCst), 6);
        client.inner().close();
        slots.shutdown();
        slots.await.unwrap();
    });
}

/// A client that gives up on a call, and a deadline, end the wait.
#[test]
fn an_http3_check_waits_no_longer_than_its_call() {
    rt::test(|| async {
        let (slots, client, seen) = start().await;
        client.inner().ready().await.unwrap();
        let ask = client.unary(with(Msg::default(), 0, &["x-wait"]), ASK, Codec::default());
        let gave_up = rt::timeout(Duration::from_millis(100), ask).await;
        assert!(gave_up.is_err(), "it waits");
        reaches(&seen.dropped, 1).await;

        let mut ask = with(Msg::default(), 0, &["x-wait"]);
        ask.set_timeout(Duration::from_millis(100));
        let expired = client.unary(ask, ASK, Codec::default()).await.unwrap_err();
        assert_eq!(expired.code(), Code::DeadlineExceeded);
        reaches(&seen.dropped, 2).await;
        assert_eq!(seen.further.load(Ordering::SeqCst), 0);
        assert_eq!(seen.placed.load(Ordering::SeqCst), 0);
        client.inner().close();
        slots.shutdown();
        slots.await.unwrap();
    });
}
