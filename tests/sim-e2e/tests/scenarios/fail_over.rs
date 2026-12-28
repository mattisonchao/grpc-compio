//! Failing over (`SlotAwareChannel` with seeds): a server dies, or is cut
//! off from the client, while calls are in flight on it, and its keys move
//! to the next server. A call lost with its server may have run there, so
//! it runs again only where it says it may: one marked idempotent is sent
//! again to another server (once, which is enough with one server lost),
//! and the next attempt of a call under a retry policy tries the other
//! servers first; both answer. Any other call lost with its server fails
//! `UNAVAILABLE` and never runs twice. No call runs on a server that
//! doesn't own its key.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use compio_sim::machine::{self, Machine};
use compio_sim::net::Group;
use compio_sim::process::{self, Process};
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{
    Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest, SlotId,
};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service, Slots};
use grpc_compio::{Code, Request, Response, Status};

/// Servers in the cluster.
const SERVERS: usize = 3;

/// The servers' port.
const PORT: u16 = 7000;

/// The keys the calls are for.
const KEYS: u64 = 12;

/// Calls in flight at once: one per worker.
const WORKERS: u64 = 6;

/// Calls each worker makes, one after another.
const CALLS: u64 = 16;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The request: the call's id. The reply: the server that ran it.
    #[prost(uint64, tag = "1")]
    value: u64,
}

type Codec = ProstCodec<Msg, Msg>;

/// What every server shares: their addresses, each key's owner, and what
/// the handlers ran.
struct Table {
    addrs: Vec<SocketAddr>,
    owners: Mutex<Vec<usize>>,
    /// Each call a handler started, and the server it ran on.
    ran: Mutex<Vec<(u64, usize)>>,
    /// The handlers running on each server.
    running: [AtomicUsize; SERVERS],
    /// Calls a server ran for a key it didn't own: must stay 0.
    wrong: AtomicUsize,
}

/// A handler running, counted in [`Table::running`] until it ends or is
/// dropped.
struct Running<'a>(&'a AtomicUsize);

impl<'a> Running<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Running(count)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Table {
    fn owner(&self, key: u64) -> usize {
        self.owners.lock().unwrap()[key as usize]
    }

    /// Moves every key `from` owns to the next server.
    fn move_off(&self, from: usize) {
        let to = (from + 1) % SERVERS;
        for owner in self.owners.lock().unwrap().iter_mut() {
            if *owner == from {
                *owner = to;
            }
        }
    }

    /// The servers each call ran on, in order.
    fn runs(&self) -> HashMap<u64, Vec<usize>> {
        let mut runs: HashMap<u64, Vec<usize>> = HashMap::new();
        for &(call, server) in self.ran.lock().unwrap().iter() {
            runs.entry(call).or_default().push(server);
        }
        runs
    }
}

/// One server's placement: its keys run here, the others are redirected to
/// their owner.
#[derive(Clone)]
struct Owners {
    table: Arc<Table>,
    me: usize,
}

impl Placement for Owners {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match self.table.owner(key.get()) {
            owner if owner == self.me => Lookup::Slot(SlotId::new(0)),
            owner => {
                let addr = self.table.addrs[owner].to_string().parse().unwrap();
                Lookup::Remote(RemoteTarget::new(addr).with_slot(SlotId::new(0)))
            }
        }
    }
}

/// The `shard-id` header is the key, on the servers and the client alike.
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

/// Notes the call and takes a few milliseconds over it, so that calls are
/// in flight when a server is lost; answers with the server's index.
struct Kv {
    me: usize,
    table: Arc<Table>,
}

impl NamedService for Kv {
    const NAME: &'static str = "test.Kv";
}

impl Service for Kv {
    async fn call(&self, call: Call) -> Status {
        let me = self.me;
        let table = self.table.clone();
        let key = call
            .headers()
            .get("shard-id")
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
        if key.is_some_and(|key| table.owner(key) != me) {
            table.wrong.fetch_add(1, Ordering::SeqCst);
        }
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                let call = req.into_inner().value;
                table.ran.lock().unwrap().push((call, me));
                let _running = Running::new(&table.running[me]);
                rt::sleep(Duration::from_millis(compio_sim::rand::range(1..40))).await;
                Ok(Response::new(Msg { value: me as u64 }))
            })
            .await
    }
}

/// Starts the servers, each a process on its own machine with one slot,
/// keys spread over them, and waits until they listen.
async fn start() -> (Arc<Table>, Vec<Process>, Vec<Machine>) {
    let dc = machine::add_datacenter();
    let hosts: Vec<Machine> = (0..SERVERS)
        .map(|i| machine::add(format!("server-{i}"), dc))
        .collect();
    let table = Arc::new(Table {
        addrs: hosts
            .iter()
            .map(|h| SocketAddr::new(h.ip(), PORT))
            .collect(),
        owners: Mutex::new((0..KEYS).map(|k| k as usize % SERVERS).collect()),
        ran: Mutex::default(),
        running: Default::default(),
        wrong: AtomicUsize::new(0),
    });
    let mut processes = Vec::new();
    for (me, &host) in hosts.iter().enumerate() {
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
                            let placement = Owners {
                                table: table.clone(),
                                me,
                            };
                            Server::builder()
                                .listen(addr)
                                // The client pings every 200 ms while it
                                // waits for an answer.
                                .http2_keepalive_min_interval(None)
                                .route_by(placement, shard)
                                .add_service(Kv {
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
    (table, processes, hosts)
}

/// The most attempts a `Put` makes, by its retry policy.
const PUT_ATTEMPTS: usize = 3;

/// `Put` is retried on `UNAVAILABLE`; `Get` has no retry policy.
const SERVICE_CONFIG: &str = r#"{"methodConfig": [{
    "name": [{"service": "test.Kv", "method": "Put"}],
    "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
        "maxBackoff": "0.05s", "backoffMultiplier": 2,
        "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#;

/// A channel to every server: server 0, then the others as seeds. Its
/// keep-alive finds a connection to a cut-off server dead within half a
/// second, and a dial to one gives up as soon.
fn channel(table: &Table) -> SlotAwareChannel {
    let endpoint = Endpoint::from_shared(format!("http://{}", table.addrs[0]))
        .unwrap()
        .service_config(SERVICE_CONFIG.parse::<ServiceConfig>().unwrap())
        .http2_keep_alive_interval(Duration::from_millis(200))
        .keep_alive_timeout(Duration::from_millis(200))
        .connect_timeout(Duration::from_millis(500));
    let seeds = table.addrs[1..]
        .iter()
        .map(|addr| addr.to_string().parse().unwrap());
    SlotAwareChannel::new(endpoint).seeds(seeds).route_by(shard)
}

/// What says a call may run again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    /// A `Get` marked idempotent: the channel sends it again, once.
    Idempotent,
    /// A `Put`, whose retry policy makes another attempt, on another
    /// server first.
    Retried,
    /// A `Get` not marked idempotent: nothing does.
    Once,
}

/// What one call did.
struct Done {
    call: u64,
    kind: Kind,
    /// The server that answered.
    answer: Result<usize, Status>,
}

/// Call `call` for `key`: the server that answered.
async fn send(
    client: &Client<SlotAwareChannel>,
    call: u64,
    key: u64,
    kind: Kind,
) -> Result<usize, Status> {
    let mut req = Request::new(Msg { value: call });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req.set_idempotent(kind == Kind::Idempotent);
    req.set_timeout(Duration::from_secs(10));
    let path = match kind {
        Kind::Retried => "/test.Kv/Put",
        Kind::Idempotent | Kind::Once => "/test.Kv/Get",
    };
    let reply = client.unary(req, path, Codec::default()).await?;
    Ok(reply.into_inner().value as usize)
}

/// How a server is lost to the client.
#[derive(Clone, Copy)]
enum Loss {
    /// Its process dies.
    Crash,
    /// The network between it and the client is cut; it runs on.
    CutOff,
}

/// Workers make calls of every kind while a random server is lost by
/// `loss` and its keys move on; then checks what each call did.
async fn lose_a_server(loss: Loss) {
    let (table, processes, machines) = start().await;
    let channel = channel(&table);
    let client = Client::new(channel.clone());
    let workers: Vec<_> = (0..WORKERS)
        .map(|worker| {
            let client = client.clone();
            rt::spawn(async move {
                let mut done = Vec::new();
                for i in 0..CALLS {
                    let call = worker * CALLS + i;
                    let key = compio_sim::rand::below(KEYS);
                    let kind = [Kind::Idempotent, Kind::Retried, Kind::Once]
                        [compio_sim::rand::below(3) as usize];
                    let answer = send(&client, call, key, kind).await;
                    done.push(Done { call, kind, answer });
                    rt::sleep(Duration::from_millis(compio_sim::rand::range(1..20))).await;
                }
                done
            })
        })
        .collect();

    rt::sleep(Duration::from_millis(compio_sim::rand::range(50..250))).await;
    // A random server is lost while it runs a call.
    let lost = compio_sim::rand::below(SERVERS as u64) as usize;
    rt::timeout(Duration::from_secs(5), async {
        while table.running[lost].load(Ordering::SeqCst) == 0 {
            rt::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the server runs a call");
    table.move_off(lost);
    match loss {
        Loss::Crash => process::kill(processes[lost]),
        Loss::CutOff => compio_sim::net::partition(machines[lost], Group::outside()),
    }
    let mut done = Vec::new();
    for worker in workers {
        done.extend(worker.await.unwrap());
    }
    channel.shutdown();

    let runs = table.runs();
    let mut moved: HashMap<Kind, usize> = HashMap::new();
    let mut failed = 0;
    for Done { call, kind, answer } in done {
        let ran = runs.get(&call).map_or(&[][..], Vec::as_slice);
        match answer {
            Ok(server) => {
                assert_eq!(
                    ran.last(),
                    Some(&server),
                    "call {call} answered where it ran"
                );
                let before = &ran[..ran.len() - 1];
                // Only a lost server may have run it before.
                assert!(
                    before.iter().all(|&s| s == lost),
                    "{kind:?} call {call} ran on {ran:?}; server {lost} was lost"
                );
                if !before.is_empty() {
                    assert_ne!(kind, Kind::Once, "call {call} ran on {ran:?}");
                    *moved.entry(kind).or_default() += 1;
                }
                // Sent again once, or as its retry policy allows.
                let most = match kind {
                    Kind::Idempotent => 2,
                    Kind::Retried => PUT_ATTEMPTS,
                    Kind::Once => 1,
                };
                assert!(ran.len() <= most, "{kind:?} call {call} ran on {ran:?}");
            }
            Err(status) => {
                assert_eq!(kind, Kind::Once, "call {call} failed: {status:?}");
                assert_eq!(status.code(), Code::Unavailable, "{status:?}");
                assert!(
                    ran.iter().all(|&s| s == lost) && ran.len() <= 1,
                    "call {call} ran on {ran:?}; server {lost} was lost"
                );
                failed += 1;
            }
        }
    }
    assert_eq!(
        table.wrong.load(Ordering::SeqCst),
        0,
        "a call ran off its owner"
    );
    compio_sim::sometimes!(
        moved.contains_key(&Kind::Idempotent),
        "an idempotent call lost with its server runs on another"
    );
    compio_sim::sometimes!(
        moved.contains_key(&Kind::Retried),
        "a retry of a call lost with its server runs on another"
    );
    compio_sim::sometimes!(failed > 0, "any other call fails with its server");
}

#[test]
fn calls_that_may_run_again_move_off_a_crashed_server() {
    rt::test(|| lose_a_server(Loss::Crash));
}

#[test]
fn calls_that_may_run_again_move_off_a_cut_off_server() {
    rt::test(|| lose_a_server(Loss::CutOff));
}
