//! `SlotAwareChannel` over many servers: it starts from seeds, follows the
//! redirects of servers whose placement answers `Lookup::Remote`, learns
//! which server owns which range of keys, and sends later calls straight
//! there.
//!
//! The cluster here is a few one-slot servers sharing one table: key
//! ranges of 100 keys each, each owned by one server. A server that
//! doesn't own a call's key redirects it to the owner, naming the range.
//! Each server counts the calls that reach its router (redirected or not)
//! and the calls its handler runs.

use crate::common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::routing::{
    KeyRange, Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest, SlotId,
};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, SlotsHandle};
use grpc_compio::{Code, Request, Response, Status};

mod failures;
mod lost;
mod settings;
mod streams;

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Msg {
    /// The request: the number of messages to send back, on streams. The
    /// reply: the server that answered.
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Msg, Msg>;

/// Keys per range.
const RANGE: u64 = 100;

/// Keys from here on loop: each server redirects them to the next one.
const LOOPING: u64 = 1_000_000;

/// Keys from here on run wherever they arrive, as far as the placement
/// goes: the `Moved` handlers redirect them by hand, by `Table::moved`.
const BY_HAND: u64 = 2_000_000;

/// What every server of a cluster shares.
#[derive(Default)]
struct Table {
    /// Each server's address, by index.
    addrs: Mutex<Vec<SocketAddr>>,
    /// The owner of each range (by `key / RANGE`); unlisted: server 0.
    owners: Mutex<HashMap<u64, usize>>,
    /// Where the `Moved` handlers send each key past [`BY_HAND`]; unlisted:
    /// wherever it arrived.
    moved: Mutex<HashMap<u64, usize>>,
}

impl Table {
    fn owner(&self, key: u64) -> usize {
        let owners = self.owners.lock().unwrap();
        owners.get(&(key / RANGE)).copied().unwrap_or(0)
    }

    fn addr(&self, server: usize) -> SocketAddr {
        self.addrs.lock().unwrap()[server]
    }

    fn target(&self, server: usize) -> RemoteTarget {
        let addr = self.addr(server).to_string().parse().unwrap();
        RemoteTarget::new(addr).with_slot(SlotId::new(0))
    }
}

/// One server's placement: its keys run here, the others' are redirected.
#[derive(Clone)]
struct Owners {
    table: Arc<Table>,
    me: usize,
}

impl Placement for Owners {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let key = key.get();
        let servers = self.table.addrs.lock().unwrap().len();
        if key >= BY_HAND {
            return Lookup::Slot(SlotId::new(0));
        }
        if key >= LOOPING {
            return Lookup::Remote(self.table.target((self.me + 1) % servers));
        }
        match self.table.owner(key) {
            owner if owner == self.me => Lookup::Slot(SlotId::new(0)),
            owner => {
                let start = key / RANGE * RANGE;
                let range = KeyRange::new(RouteKey::from(start), RouteKey::from(start + RANGE));
                Lookup::Remote(self.table.target(owner).with_range(range))
            }
        }
    }
}

/// What one server counts.
#[derive(Default)]
struct Counts {
    /// Calls that reached its router.
    arrived: AtomicUsize,
    /// Of those, calls whose client said it follows redirects.
    following: AtomicUsize,
    /// Calls its handler ran.
    ran: AtomicUsize,
    /// Request messages its handlers read.
    messages: AtomicUsize,
    /// `authorization` values the calls carried.
    authorizations: AtomicUsize,
    /// `Flaky` calls it failed: it fails the first.
    flaked: AtomicUsize,
    /// `Stuck` calls it held: server 0 holds the first.
    stuck: AtomicUsize,
}

/// The cluster's router, on servers and clients alike: the `shard-id`
/// header is the key; with `by-message` instead, the request message's
/// value is.
fn route(req: &RouteRequest<'_>) -> Route {
    if let Some(key) = shard(req.metadata()) {
        return Route::Key(RouteKey::from(key));
    }
    if req.metadata().get("by-message").is_none() {
        return Route::Here;
    }
    match req.message() {
        None => Route::ReadMessage,
        Some(bytes) => match <Msg as prost::Message>::decode(bytes) {
            Ok(message) => Route::Key(RouteKey::from(message.value as u64)),
            Err(_) => Route::Here,
        },
    }
}

/// The `shard-id` header is the key.
fn shard(metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

/// The cluster's service: answers with the server's index.
#[derive(Clone)]
struct Where {
    me: usize,
    table: Arc<Table>,
    counts: Arc<Counts>,
}

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        self.counts.ran.fetch_add(1, Ordering::SeqCst);
        let me = self.me as i64;
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            // Fails the first call that reaches it, `UNAVAILABLE`.
            "/test.Where/Flaky" if self.counts.flaked.fetch_add(1, Ordering::SeqCst) == 0 => {
                Status::unavailable("flaky")
            }
            // The first on server 0 never ends, until its client goes.
            "/test.Where/Stuck"
                if self.me == 0 && self.counts.stuck.fetch_add(1, Ordering::SeqCst) == 0 =>
            {
                std::future::pending().await
            }
            "/test.Where/Unary" | "/test.Where/Flaky" | "/test.Where/Stuck" => {
                let counts = self.counts.clone();
                grpc.unary(call, move |_req: Request<Msg>| async move {
                    counts.messages.fetch_add(1, Ordering::SeqCst);
                    Ok(Response::new(Msg { value: me }))
                })
                .await
            }
            "/test.Where/Sum" => {
                let counts = self.counts.clone();
                grpc.client_streaming(call, move |req: Request<_>| async move {
                    let mut messages = req.into_inner();
                    let mut sum = 0;
                    while let Some(message) = messages.next().await {
                        let message: Msg = message?;
                        counts.messages.fetch_add(1, Ordering::SeqCst);
                        sum += message.value;
                    }
                    Ok(Response::new(Msg {
                        value: me * 1000 + sum,
                    }))
                })
                .await
            }
            "/test.Where/Watch" => {
                grpc.server_streaming(call, move |req: Request<Msg>| async move {
                    let count = req.into_inner().value;
                    let messages =
                        futures_util::stream::iter((0..count).map(move |_| Ok(Msg { value: me })));
                    Ok(Response::new(Box::pin(messages)))
                })
                .await
            }
            // Headers, then (when the key moved elsewhere) a redirect
            // written by hand: before any message (`Moved`), or after one
            // (`MovedLate`).
            "/test.Where/Moved" | "/test.Where/MovedLate" => {
                let late = call.path().ends_with("Late");
                let table = self.table.clone();
                let me = self.me;
                grpc.server_streaming(call, move |req: Request<Msg>| async move {
                    let key = shard(req.metadata()).unwrap_or(0);
                    let owner = table.moved.lock().unwrap().get(&key).copied();
                    let count = req.into_inner().value;
                    let here = Ok(Msg { value: me as i64 });
                    let messages: Vec<Result<Msg, Status>> = match owner {
                        Some(owner) if owner != me => {
                            let first = late.then_some(here);
                            first
                                .into_iter()
                                .chain([Err(redirect_to(table.addr(owner)))])
                                .collect()
                        }
                        _ => (0..count).map(|_| here.clone()).collect(),
                    };
                    Ok(Response::new(Box::pin(futures_util::stream::iter(
                        messages,
                    ))))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// A redirect to `addr`, written by hand.
fn redirect_to(addr: SocketAddr) -> Status {
    let mut trailers = MetadataMap::new();
    let to = MetadataValue::try_from(addr.to_string()).unwrap();
    trailers.insert("grpc-compio-redirect-to", to);
    Status::with_metadata(Code::Unavailable, "moved", trailers)
}

/// A running cluster.
struct Cluster {
    table: Arc<Table>,
    counts: Vec<Arc<Counts>>,
    handles: Vec<Option<SlotsHandle>>,
}

impl Cluster {
    /// `n` servers, all ranges on server 0 until the test moves them.
    async fn start(n: usize) -> Cluster {
        let table = Arc::new(Table::default());
        let mut counts = Vec::new();
        let mut handles = Vec::new();
        for me in 0..n {
            let count = Arc::new(Counts::default());
            let (table_, count_) = (table.clone(), count.clone());
            let (handle, addr) = common::on_slots(1, move |_slot, server: Server| {
                let counted = count_.clone();
                let router = move |req: &RouteRequest<'_>| {
                    // Once per call: a router that reads the message is
                    // asked again with it.
                    if req.message().is_none() {
                        counted.arrived.fetch_add(1, Ordering::SeqCst);
                        let auth = req.metadata().get_all("authorization").iter().count();
                        counted.authorizations.fetch_add(auth, Ordering::SeqCst);
                    }
                    if req.message().is_none() && req.follows_redirects() {
                        counted.following.fetch_add(1, Ordering::SeqCst);
                    }
                    route(req)
                };
                let placement = Owners {
                    table: table_.clone(),
                    me,
                };
                server.route_by(placement, router).add_service(Where {
                    me,
                    table: table_.clone(),
                    counts: count_.clone(),
                })
            })
            .await;
            table.addrs.lock().unwrap().push(addr);
            counts.push(count);
            handles.push(Some(handle));
        }
        Cluster {
            table,
            counts,
            handles,
        }
    }

    fn addr(&self, server: usize) -> SocketAddr {
        self.table.addr(server)
    }

    /// Places the range holding `key` on `server`.
    fn place(&self, key: u64, server: usize) {
        self.table
            .owners
            .lock()
            .unwrap()
            .insert(key / RANGE, server);
    }

    /// Calls that reached each server's router.
    fn arrived(&self) -> Vec<usize> {
        self.counts
            .iter()
            .map(|c| c.arrived.load(Ordering::SeqCst))
            .collect()
    }

    /// Calls each server's handler ran.
    fn ran(&self) -> Vec<usize> {
        self.counts
            .iter()
            .map(|c| c.ran.load(Ordering::SeqCst))
            .collect()
    }

    /// A channel whose seeds are `seeds`, the first as its endpoint.
    fn channel(&self, seeds: &[usize]) -> SlotAwareChannel {
        self.channel_with(seeds, |endpoint| endpoint)
    }

    /// [`channel`](Self::channel), its endpoint tuned by `tune`.
    fn channel_with(
        &self,
        seeds: &[usize],
        tune: impl FnOnce(Endpoint) -> Endpoint,
    ) -> SlotAwareChannel {
        let endpoint = Endpoint::from_shared(format!("http://{}", self.addr(seeds[0]))).unwrap();
        let endpoint = tune(endpoint);
        let more = seeds[1..]
            .iter()
            .map(|&s| self.addr(s).to_string().parse().unwrap());
        SlotAwareChannel::new(endpoint).seeds(more).route_by(route)
    }

    /// Stops `server`.
    async fn kill(&mut self, server: usize) {
        if let Some(handle) = self.handles[server].take() {
            common::stop_slots(handle).await;
        }
    }

    async fn stop(mut self) {
        for server in 0..self.handles.len() {
            self.kill(server).await;
        }
    }
}

/// A unary call for `key`: the server that answered.
async fn unary(c: &Client<SlotAwareChannel>, key: u64) -> Result<i64, Status> {
    let mut req = Request::new(Msg { value: 0 });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    let reply = c.unary(req, "/test.Where/Unary", Codec::default()).await?;
    Ok(reply.into_inner().value)
}

#[test]
fn a_cold_cache_goes_through_a_seed() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(3).await;
        cluster.place(150, 2);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        assert_eq!(unary(&c, 150).await.unwrap(), 2, "the owner answered");
        assert_eq!(cluster.arrived(), [1, 0, 1], "through the seed");
        assert_eq!(cluster.ran(), [0, 0, 1], "the seed ran nothing");
        assert_eq!(cluster.counts[0].following.load(Ordering::SeqCst), 1);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_warm_cache_goes_straight_to_the_owner() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(3).await;
        cluster.place(150, 2);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        unary(&c, 150).await.unwrap();
        // Any key of the range the redirect named goes straight there.
        for key in [100, 150, 199] {
            assert_eq!(unary(&c, key).await.unwrap(), 2);
        }
        assert_eq!(cluster.arrived(), [1, 0, 4]);
        // A key outside it goes to the seed again.
        assert_eq!(unary(&c, 250).await.unwrap(), 0);
        assert_eq!(cluster.arrived(), [2, 0, 4]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_stale_cache_is_redirected_again() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(3).await;
        cluster.place(150, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        assert_eq!(unary(&c, 150).await.unwrap(), 1);
        assert_eq!(cluster.arrived(), [1, 1, 0]);
        // The range moves: the cached owner redirects the call on.
        cluster.place(150, 2);
        assert_eq!(unary(&c, 150).await.unwrap(), 2);
        assert_eq!(cluster.arrived(), [1, 2, 1], "the seed wasn't asked");
        // And the cache follows.
        assert_eq!(unary(&c, 160).await.unwrap(), 2);
        assert_eq!(cluster.arrived(), [1, 2, 2]);
        assert_eq!(cluster.ran(), [0, 1, 2]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_client_stream_is_sent_again_whole() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        cluster.place(7, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        let messages = futures_util::stream::iter((1..=4).map(|value| Msg { value }));
        let mut req = Request::new(messages);
        req.metadata_mut().insert("shard-id", "7".parse().unwrap());
        let reply = c
            .client_streaming(req, "/test.Where/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1000 + 10, "all four, on server 1");
        assert_eq!(cluster.counts[0].messages.load(Ordering::SeqCst), 0);
        assert_eq!(cluster.counts[1].messages.load(Ordering::SeqCst), 4);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_call_without_a_key_goes_to_a_seed() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let channel = cluster.channel(&[1]);
        let c = Client::new(channel.clone());
        // No key: server 1 runs it.
        let reply = c
            .unary(
                Request::new(Msg { value: 0 }),
                "/test.Where/Unary",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1);
        assert_eq!(cluster.arrived(), [0, 1]);
        channel.shutdown();
        cluster.stop().await;
    });
}

/// A unary call whose key is its message: the server that answered.
async fn by_message(c: &Client<SlotAwareChannel>, key: u64) -> Result<i64, Status> {
    let mut req = Request::new(Msg { value: key as i64 });
    req.metadata_mut()
        .insert("by-message", "1".parse().unwrap());
    let reply = c.unary(req, "/test.Where/Unary", Codec::default()).await?;
    Ok(reply.into_inner().value)
}

#[test]
fn a_key_in_the_message_is_found_on_the_client() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(3).await;
        cluster.place(150, 2);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        assert_eq!(by_message(&c, 150).await.unwrap(), 2);
        assert_eq!(cluster.arrived(), [1, 0, 1], "through the seed");
        // The channel knew the key, so it learned the range.
        assert_eq!(by_message(&c, 160).await.unwrap(), 2);
        assert_eq!(cluster.arrived(), [1, 0, 2], "straight there");
        channel.shutdown();
        cluster.stop().await;
    });
}
