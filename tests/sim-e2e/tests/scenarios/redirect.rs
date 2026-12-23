//! Redirects between servers (`Lookup::Remote`) while keys move between
//! them: each server serves the keys it owns and redirects the rest to their
//! owner. A client that follows redirects, and caches where each key went,
//! resends every call until it runs. Every call runs exactly once, however
//! often it was redirected, on a server that owned its key while the call
//! was in flight. A stale cache entry costs another redirect, never a call
//! run by the wrong server.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use compio_sim::machine;
use compio_sim::process;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{
    KeyRange, Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest, SlotId,
};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, Slots};
use grpc_compio::{Code, Request, Response, Status};
use prost::Message;

/// The servers, and the slots of each.
const SERVERS: usize = 3;
const SLOTS: u32 = 2;

/// The servers' port.
const PORT: u16 = 80;

/// The keys the calls are for.
const KEYS: u64 = 6;

/// How many redirects a call may follow before the scenario fails it.
const MAX_HOPS: usize = 16;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(uint64, tag = "1")]
    key: u64,
    /// Which call this is; in an answer, also which server ran it.
    #[prost(uint64, tag = "2")]
    call: u64,
    #[prost(uint64, tag = "3")]
    server: u64,
}

type Codec = ProstCodec<Msg, Msg>;

/// The key is the `shard-id` header, or else the first message's.
fn router(req: &RouteRequest<'_>) -> Route {
    if let Some(value) = req.metadata().get("shard-id") {
        let key = value.to_str().ok().and_then(|v| v.parse::<u64>().ok());
        return match key {
            Some(key) => Route::Key(RouteKey::from(key)),
            None => Route::Reject(Status::invalid_argument("bad shard-id")),
        };
    }
    match req.message() {
        None => Route::ReadMessage,
        Some(_) if req.message_missing() => Route::Here,
        Some(bytes) => match Msg::decode(bytes) {
            Ok(m) => Route::Key(RouteKey::from(m.key)),
            Err(_) => Route::Reject(Status::invalid_argument("not a Msg")),
        },
    }
}

/// Which server owns each key, and since when.
struct Table {
    addrs: Vec<SocketAddr>,
    owners: HashMap<u64, Vec<(Instant, usize)>>,
}

impl Table {
    fn new(addrs: Vec<SocketAddr>) -> Self {
        let now = rt::now();
        let owners = (0..KEYS)
            .map(|k| (k, vec![(now, k as usize % SERVERS)]))
            .collect();
        Table { addrs, owners }
    }

    fn owner(&self, key: u64) -> usize {
        self.owners[&key].last().expect("an owner").1
    }

    /// Whether `server` owned `key` at some time in `from..=to`.
    fn owned(&self, key: u64, server: usize, from: Instant, to: Instant) -> bool {
        let owners = &self.owners[&key];
        owners.iter().enumerate().any(|(i, &(since, owner))| {
            let until = owners.get(i + 1).map(|&(next, _)| next);
            owner == server && since <= to && until.is_none_or(|until| until >= from)
        })
    }
}

type Shared = Arc<Mutex<Table>>;

/// One server's view of the table: its own keys on its slots, the others
/// redirected to their owner, one key per range.
#[derive(Clone)]
struct View {
    me: usize,
    table: Shared,
}

impl Placement for View {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let k = key.get();
        let slot = SlotId::new((k % u64::from(SLOTS)) as u32);
        let table = self.table.lock().unwrap();
        if k >= KEYS {
            return Lookup::Here;
        }
        let owner = table.owner(k);
        if owner == self.me {
            return Lookup::Slot(slot);
        }
        let addr = table.addrs[owner].to_string().parse().expect("host:port");
        let range = KeyRange::new(key, RouteKey::from(k + 1));
        Lookup::Remote(RemoteTarget::new(addr).with_slot(slot).with_range(range))
    }
}

/// What the handlers ran: each call, and the server that ran it.
type Ran = Arc<Mutex<Vec<(u64, usize)>>>;

struct Keyed {
    server: usize,
    ran: Ran,
}

impl NamedService for Keyed {
    const NAME: &'static str = "test.Keyed";
}

impl Service for Keyed {
    async fn call(&self, call: Call) -> Status {
        let (server, ran) = (self.server, self.ran.clone());
        let mut grpc = Grpc::new(Codec::default());
        let answer = move |m: Msg| Msg {
            server: server as u64,
            ..m
        };
        match call.path() {
            "/test.Keyed/One" => {
                grpc.unary(call, move |req: Request<Msg>| async move {
                    let m = req.into_inner();
                    ran.lock().unwrap().push((m.call, server));
                    Ok(Response::new(answer(m)))
                })
                .await
            }
            "/test.Keyed/Many" => {
                grpc.client_streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let mut messages = req.into_inner();
                    let first = messages
                        .message()
                        .await?
                        .ok_or_else(|| Status::invalid_argument("no first message"))?;
                    ran.lock().unwrap().push((first.call, server));
                    while messages.message().await?.is_some() {}
                    Ok(Response::new(answer(first)))
                })
                .await
            }
            "/test.Keyed/Ping" => Status::ok(""),
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Starts the servers, each on its own machine.
fn start_servers(ran: &Ran) -> Shared {
    let dc = machine::add_datacenter();
    let hosts: Vec<_> = (0..SERVERS)
        .map(|i| machine::add(format!("server-{i}"), dc))
        .collect();
    let addrs = hosts
        .iter()
        .map(|h| SocketAddr::new(h.ip(), PORT))
        .collect();
    let table: Shared = Arc::new(Mutex::new(Table::new(addrs)));
    for (me, host) in hosts.into_iter().enumerate() {
        let (table, ran) = (table.clone(), ran.clone());
        process::Builder::new(format!("server-{me}"))
            .machine(host)
            .cores(SLOTS as usize)
            .spawn(move || {
                let (table, ran) = (table.clone(), ran.clone());
                async move {
                    let addr = SocketAddr::from(([0, 0, 0, 0], PORT));
                    let placement = View { me, table };
                    let slots = Slots::new("server", SLOTS as usize)
                        .add_server(move |_slot| {
                            Server::builder()
                                .listen(addr)
                                .route_by(placement.clone(), router)
                                .add_service(Keyed {
                                    server: me,
                                    ran: ran.clone(),
                                })
                        })
                        .serve();
                    slots.ready().await.unwrap();
                    slots.await.unwrap();
                }
            });
    }
    table
}

/// Moves a random key to a random server every few milliseconds, at once:
/// a server's next lookup sees it.
async fn move_keys(table: Shared) {
    loop {
        rt::sleep(Duration::from_millis(compio_sim::rand::range(1..8))).await;
        let key = compio_sim::rand::below(KEYS);
        let to = compio_sim::rand::below(SERVERS as u64) as usize;
        let now = rt::now();
        table
            .lock()
            .unwrap()
            .owners
            .get_mut(&key)
            .unwrap()
            .push((now, to));
    }
}

/// A client that follows redirects: a connection per server, and where it
/// last found each key.
struct Follower {
    channels: HashMap<String, Client<Channel>>,
    seeds: Vec<String>,
    cache: HashMap<u64, String>,
}

impl Follower {
    fn new(addrs: &[SocketAddr]) -> Self {
        Follower {
            channels: HashMap::new(),
            seeds: addrs.iter().map(SocketAddr::to_string).collect(),
            cache: HashMap::new(),
        }
    }

    fn client(&mut self, addr: &str) -> Client<Channel> {
        let made = || {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            Client::new(endpoint.connect_lazy())
        };
        self.channels
            .entry(addr.to_owned())
            .or_insert_with(made)
            .clone()
    }

    /// Runs call `call` for `key`: where the cache says, or at a random
    /// seed, following redirects. The server that ran it, and how many
    /// redirects it followed.
    async fn run(&mut self, call: u64, key: u64) -> (usize, usize) {
        let kind = compio_sim::rand::below(3);
        for hops in 0..MAX_HOPS {
            let addr = match self.cache.get(&key) {
                Some(addr) => addr.clone(),
                None => self.seeds[compio_sim::rand::below(SERVERS as u64) as usize].clone(),
            };
            let client = self.client(&addr);
            let m = Msg {
                key,
                call,
                server: 0,
            };
            let answer = match kind {
                // The key in a header.
                0 => {
                    let mut req = Request::new(m);
                    let shard = key.to_string().parse().unwrap();
                    req.metadata_mut().insert("shard-id", shard);
                    req.metadata_mut()
                        .insert("grpc-compio-redirect", "1".parse().unwrap());
                    client.unary(req, "/test.Keyed/One", Codec::default()).await
                }
                // Only in the message: read to route it.
                1 => {
                    let req = Request::new(m);
                    client.unary(req, "/test.Keyed/One", Codec::default()).await
                }
                // The first message of a stream that goes on.
                _ => {
                    let more = Msg {
                        key: u64::MAX,
                        ..m.clone()
                    };
                    let input = futures_util::stream::iter([m, more.clone(), more]);
                    let req = Request::new(input);
                    client
                        .client_streaming(req, "/test.Keyed/Many", Codec::default())
                        .await
                }
            };
            match answer {
                Ok(reply) => {
                    let reply = reply.into_inner();
                    assert_eq!(reply.call, call);
                    return (reply.server as usize, hops);
                }
                Err(status) => {
                    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
                    let target = RemoteTarget::from_status(&status)
                        .unwrap_or_else(|| panic!("not a redirect: {status:?}"));
                    let range = target.range().expect("a range");
                    assert!(range.contains(RouteKey::from(key)), "{range:?} for {key}");
                    assert_eq!(
                        target.slot(),
                        Some(SlotId::new((key % u64::from(SLOTS)) as u32))
                    );
                    self.cache.insert(key, target.addr().to_string());
                }
            }
        }
        panic!("call {call} for key {key} redirected more than {MAX_HOPS} times");
    }
}

#[test]
fn redirected_calls_run_once_on_an_owner_while_keys_move() {
    rt::test(|| async {
        let ran = Ran::default();
        let table = start_servers(&ran);
        let addrs = table.lock().unwrap().addrs.clone();
        // Up once each server answers.
        let mut follower = Follower::new(&addrs);
        for addr in &addrs {
            let client = follower.client(&addr.to_string());
            rt::timeout(Duration::from_secs(30), async {
                let up = Msg {
                    key: KEYS,
                    ..Msg::default()
                };
                let ping = || {
                    client.unary(
                        Request::new(up.clone()),
                        "/test.Keyed/Ping",
                        Codec::default(),
                    )
                };
                while ping()
                    .await
                    .err()
                    .is_some_and(|s| s.code() == Code::Unavailable)
                {
                    rt::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the server answers");
        }
        rt::spawn(move_keys(table.clone())).detach();

        let calls = 60;
        let mut done = Vec::new();
        for call in 0..calls {
            let key = compio_sim::rand::below(KEYS);
            let start = rt::now();
            let (server, hops) = follower.run(call, key).await;
            done.push((call, key, server, hops, start, rt::now()));
            if compio_sim::rand::chance(0.3) {
                rt::sleep(Duration::from_millis(compio_sim::rand::range(1..10))).await;
            }
        }

        // Each call ran once, where it answered, however often it was
        // redirected: a redirected call never ran.
        let mut by_call: HashMap<u64, Vec<usize>> = HashMap::new();
        for &(call, server) in ran.lock().unwrap().iter() {
            by_call.entry(call).or_default().push(server);
        }
        let table = table.lock().unwrap();
        let (mut redirected, mut twice) = (0, 0);
        for (call, key, server, hops, start, end) in done {
            assert_eq!(
                by_call[&call],
                [server],
                "call {call} ran once, where it answered"
            );
            assert!(
                table.owned(key, server, start, end),
                "call {call} for key {key} ran on server {server}, which didn't own it: {:?}",
                table.owners[&key]
            );
            redirected += usize::from(hops > 0);
            twice += usize::from(hops > 1);
        }
        assert_eq!(by_call.len(), calls as usize, "every call ran");
        compio_sim::sometimes!(redirected > 0, "calls are redirected to their key's owner");
        compio_sim::sometimes!(twice > 0, "a stale redirect leads to a second one");
    });
}
