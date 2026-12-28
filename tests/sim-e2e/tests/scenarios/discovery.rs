//! Route-based discovery (`SlotAwareChannel::seeds`): servers whose
//! placement answers `Lookup::Remote` redirect calls they don't own, and
//! the channel follows, learns the ranges, and goes straight to the owner
//! afterwards. Every call either runs on its key's owner or fails
//! `UNAVAILABLE`; none runs on a server that doesn't own its key.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use compio_sim::machine;
use compio_sim::process::{self, Process};
use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{
    KeyRange, Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest, SlotId,
};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, Slots};
use grpc_compio::{Code, Request, Response, Status};

/// Servers in the cluster.
const SERVERS: usize = 3;

/// The servers' port.
const PORT: u16 = 7000;

/// Keys per range.
const RANGE: u64 = 100;

/// Keys from here on loop: each server redirects them to the next.
const LOOPING: u64 = 1_000_000;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The request: messages wanted, on streams. The reply: the server.
    #[prost(uint64, tag = "1")]
    value: u64,
}

type Codec = ProstCodec<Msg, Msg>;

/// What every server shares: their addresses, who owns each range
/// (unlisted: server 0), and what each server saw.
struct Table {
    addrs: Vec<SocketAddr>,
    owners: Mutex<HashMap<u64, usize>>,
    /// Calls that reached each server's router.
    arrived: [AtomicUsize; SERVERS],
    /// Calls a server ran for a key it doesn't own: must stay 0.
    wrong: AtomicUsize,
}

impl Table {
    fn owner(&self, key: u64) -> usize {
        let owners = self.owners.lock().unwrap();
        owners.get(&(key / RANGE)).copied().unwrap_or(0)
    }

    fn place(&self, key: u64, server: usize) {
        self.owners.lock().unwrap().insert(key / RANGE, server);
    }

    fn arrived(&self) -> Vec<usize> {
        self.arrived
            .iter()
            .map(|a| a.load(Ordering::SeqCst))
            .collect()
    }

    fn target(&self, server: usize) -> RemoteTarget {
        let addr = self.addrs[server].to_string().parse().unwrap();
        RemoteTarget::new(addr).with_slot(SlotId::new(0))
    }
}

#[derive(Clone)]
struct Owners {
    table: Arc<Table>,
    me: usize,
}

impl Placement for Owners {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let key = key.get();
        if key >= LOOPING {
            return Lookup::Remote(self.table.target((self.me + 1) % SERVERS));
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

fn shard(req: &RouteRequest<'_>) -> Route {
    match req
        .metadata()
        .get("shard-id")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
    {
        Some(key) => Route::Key(RouteKey::from(key)),
        None => Route::Here,
    }
}

struct Where {
    me: usize,
    table: Arc<Table>,
}

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let me = self.me as u64;
        let key = call
            .headers()
            .get("shard-id")
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
        if key.is_some_and(|key| self.table.owner(key) != self.me) {
            self.table.wrong.fetch_add(1, Ordering::SeqCst);
        }
        let mut grpc = Grpc::new(Codec::default());
        if call.path() == "/test.Where/Watch" {
            return grpc
                .server_streaming(call, move |req: Request<Msg>| async move {
                    let count = req.into_inner().value;
                    let messages = (0..count).map(move |_| Ok(Msg { value: me }));
                    Ok(Response::new(Box::pin(futures_util::stream::iter(
                        messages,
                    ))))
                })
                .await;
        }
        grpc.unary(call, move |_req: Request<Msg>| async move {
            Ok(Response::new(Msg { value: me }))
        })
        .await
    }
}

/// Starts the servers, each a process on its own machine with one slot,
/// and waits until they listen.
async fn start() -> (Arc<Table>, Vec<Process>) {
    let dc = machine::add_datacenter();
    let hosts: Vec<_> = (0..SERVERS)
        .map(|i| machine::add(format!("server-{i}"), dc))
        .collect();
    let table = Arc::new(Table {
        addrs: hosts
            .iter()
            .map(|h| SocketAddr::new(h.ip(), PORT))
            .collect(),
        owners: Mutex::default(),
        arrived: Default::default(),
        wrong: AtomicUsize::new(0),
    });
    let mut processes = Vec::new();
    for (me, host) in hosts.into_iter().enumerate() {
        let table = table.clone();
        let spawned = process::Builder::new(format!("server-{me}"))
            .machine(host)
            .cores(1)
            .spawn(move || {
                let table = table.clone();
                async move {
                    let addr = SocketAddr::from(([0, 0, 0, 0], PORT));
                    let slots = Slots::new("server", 1)
                        .add_server(move |_slot| {
                            let counted = table.clone();
                            let router = move |req: &RouteRequest<'_>| {
                                counted.arrived[me].fetch_add(1, Ordering::SeqCst);
                                shard(req)
                            };
                            let placement = Owners {
                                table: table.clone(),
                                me,
                            };
                            Server::builder()
                                .listen(addr)
                                .route_by(placement, router)
                                .add_service(Where {
                                    me,
                                    table: table.clone(),
                                })
                        })
                        .serve();
                    slots.ready().await.unwrap();
                    slots.await.unwrap();
                }
            });
        processes.push(spawned);
    }
    // Every server listens well within a second.
    rt::sleep(Duration::from_secs(1)).await;
    (table, processes)
}

/// A channel seeded with servers `seeds`.
fn channel(table: &Table, seeds: &[usize]) -> SlotAwareChannel {
    let endpoint = Endpoint::from_shared(format!("http://{}", table.addrs[seeds[0]])).unwrap();
    let more = seeds[1..]
        .iter()
        .map(|&s| table.addrs[s].to_string().parse().unwrap());
    SlotAwareChannel::new(endpoint).seeds(more).route_by(shard)
}

async fn unary(c: &Client<SlotAwareChannel>, key: u64) -> Result<u64, Status> {
    let mut req = Request::new(Msg { value: 0 });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req.set_timeout(Duration::from_secs(5));
    let reply = c.unary(req, "/test.Where/Unary", Codec::default()).await?;
    Ok(reply.into_inner().value)
}

#[test]
fn redirects_teach_the_client_where_ranges_live() {
    rt::test(|| async {
        let (table, _servers) = start().await;
        table.place(150, 2);
        let channel = channel(&table, &[0]);
        let c = Client::new(channel.clone());

        // A cold cache: through the seed.
        assert_eq!(unary(&c, 150).await.unwrap(), 2);
        assert_eq!(table.arrived(), [1, 0, 1]);
        // A warm one: straight to the owner, for any key of the range.
        assert_eq!(unary(&c, 199).await.unwrap(), 2);
        assert_eq!(table.arrived(), [1, 0, 2]);
        // A stale one: the old owner redirects again.
        table.place(150, 1);
        assert_eq!(unary(&c, 150).await.unwrap(), 1);
        assert_eq!(table.arrived(), [1, 1, 3]);
        assert_eq!(unary(&c, 101).await.unwrap(), 1);
        assert_eq!(table.arrived(), [1, 2, 3]);
        assert_eq!(table.wrong.load(Ordering::SeqCst), 0);
        channel.shutdown();
    });
}

#[test]
fn redirects_stop_at_the_limit() {
    rt::test(|| async {
        let (table, _servers) = start().await;
        let channel = channel(&table, &[0]);
        let c = Client::new(channel.clone());
        let status = unary(&c, LOOPING).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(RemoteTarget::from_status(&status).is_some());
        let arrived: usize = table.arrived().iter().sum();
        assert_eq!(arrived, 4, "one try, three redirects");
        channel.shutdown();
    });
}

#[test]
fn a_dead_owner_is_forgotten() {
    rt::test(|| async {
        let (table, servers) = start().await;
        table.place(150, 1);
        let channel = channel(&table, &[0, 2]);
        let c = Client::new(channel.clone());
        assert_eq!(unary(&c, 150).await.unwrap(), 1);
        process::kill(servers[1]);
        table.place(150, 2);
        // The cached owner is gone. A call sent before the channel noticed
        // fails UNAVAILABLE (it may have reached the server, and neither it
        // nor a retry policy says it may run twice, so it isn't sent again:
        // see `fail_over`); the server is forgotten, and the next call goes
        // to a seed, and on.
        match unary(&c, 150).await {
            Ok(server) => assert_eq!(server, 2),
            Err(status) => assert_eq!(status.code(), Code::Unavailable),
        }
        assert_eq!(unary(&c, 150).await.unwrap(), 2);
        assert_eq!(unary(&c, 150).await.unwrap(), 2);
        assert_eq!(table.wrong.load(Ordering::SeqCst), 0);
        channel.shutdown();
    });
}

#[test]
fn a_stream_redirected_before_it_starts_opens_at_the_owner() {
    rt::test(|| async {
        let (table, _servers) = start().await;
        table.place(7, 2);
        let channel = channel(&table, &[0]);
        let c = Client::new(channel.clone());
        let mut req = Request::new(Msg { value: 3 });
        req.metadata_mut().insert("shard-id", "7".parse().unwrap());
        req.set_timeout(Duration::from_secs(5));
        let mut stream = c
            .server_streaming(req, "/test.Where/Watch", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut got = Vec::new();
        while let Some(message) = stream.next().await {
            got.push(message.unwrap().value);
        }
        assert_eq!(got, [2, 2, 2]);
        assert_eq!(table.arrived(), [1, 0, 1]);
        channel.shutdown();
    });
}
