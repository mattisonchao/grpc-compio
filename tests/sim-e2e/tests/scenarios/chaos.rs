//! Chaos workloads (#50): a replicated KV and streaming calls on a
//! `Cluster`, while the seed partitions the network, crashes, restarts,
//! powers off and drains nodes, adds latency, crashes clients and fires
//! `fault::chaos_on` at the fault sites. Each workload checks invariants
//! at the end:
//!
//! - the KV's history is linearizable (`RpcHistory::check_kv`);
//! - every stream ends with a status before its deadline (none hangs), a
//!   stream that ended OK delivered every message once and in order, and a
//!   stream that failed delivered a gapless prefix, without duplicates, on
//!   both sides;
//! - once the nemesis healed every fault, each surviving client makes
//!   progress again (chaos still on) within a bounded virtual time. Progress
//!   during the faults isn't required: a seed may keep the KV's primary
//!   down for most of the run, and channels fail calls fast while they wait
//!   out their reconnect backoff.
//!
//! The per-push run uses the usual seed count; `just sim-chaos [seeds]`
//! runs only these tests, with many seeds. `CHAOS_TRACE=1` prints a run's
//! timeline (faults, and each KV call's outcome) for a replayed seed.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio_sim::linearizability::{KvOp, KvRet};
use futures_util::StreamExt;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt::sim::fault::{self, Site};
use grpc_compio::rt::sim::history::RpcHistory;
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

use crate::certs::Pki;

const NODES: usize = 3;
const PORT: u16 = 50051;

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// A number in `range`, from the seed.
fn draw(range: std::ops::Range<u64>) -> u64 {
    compio_sim::rand::range(range)
}

// ---------------------------------------------------------------------------
// Transport: plain or TLS, the same for clients and for node-to-node calls.

/// How nodes and clients reach a node.
#[derive(Clone)]
enum Transport {
    Plain,
    Tls(Rc<Pki>),
}

impl Transport {
    fn serve(&self) -> Server {
        match self {
            Transport::Plain => Server::builder(),
            Transport::Tls(pki) => Server::builder().tls_config(pki.server()).unwrap(),
        }
    }

    /// A lazy channel to node `index`, with `config`.
    fn channel(&self, index: usize, config: &str) -> Channel {
        let config = config.parse::<ServiceConfig>().unwrap();
        let endpoint = match self {
            Transport::Plain => Endpoint::from_shared(format!("http://kv-{index}:{PORT}")).unwrap(),
            Transport::Tls(pki) => Endpoint::from_shared(format!("https://kv-{index}:{PORT}"))
                .unwrap()
                .tls_config(pki.client().domain_name("localhost"))
                .unwrap(),
        };
        endpoint
            .connect_timeout(Duration::from_secs(1))
            .service_config(config)
            .connect_lazy()
    }
}

/// Retries what surely didn't happen (UNAVAILABLE), for every method; the
/// KV's writes are idempotent, so a retry of one that did happen is safe.
const RETRY: &str = r#"{"methodConfig": [{"name": [{}], "retryPolicy": {
    "maxAttempts": 3, "initialBackoff": "0.05s", "maxBackoff": "0.5s",
    "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#;

/// Hedges reads, which are safe to send twice.
const HEDGE_READS: &str = r#"{"methodConfig": [
    {"name": [{"service": "chaos.Kv", "method": "Get"}], "hedgingPolicy": {
        "maxAttempts": 2, "hedgingDelay": "0.2s", "nonFatalStatusCodes": ["UNAVAILABLE"]}},
    {"name": [{}], "retryPolicy": {
        "maxAttempts": 3, "initialBackoff": "0.05s", "maxBackoff": "0.5s",
        "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#;

// ---------------------------------------------------------------------------
// Chaos: the fault sites, and a seeded schedule of network and node faults.

/// Arms chaos at every site the workloads go through (all but xDS, and
/// TLS on plain runs). The transport sites are reached at every socket
/// read and write, so they fire far less often than the RPC sites.
fn arm_chaos(tls: bool) {
    // A site that a seed happens not to reach (no retry ran, say) is fine.
    compio_sim::buggify::allow_unreached();
    fault::chaos_on(
        [
            Site::ClientCall,
            Site::ClientMessage,
            Site::ServerCall,
            Site::ServerMessage,
            Site::ClientStream,
            Site::ClientPick,
            Site::ClientAttempt,
            Site::ServerShutdown,
        ],
        0.03,
    )
    .unwrap();
    let mut connection = vec![
        Site::ServerConnection,
        Site::ClientConnect,
        Site::ServerAccept,
    ];
    if tls {
        connection.push(Site::TlsHandshake);
    }
    fault::chaos_on(connection, 0.05).unwrap();
    fault::chaos_on([Site::Read, Site::Write], 0.002).unwrap();
    fault::chaos_on([Site::Timer], 0.01).unwrap();
}

/// The sites every run must have fired at least once: chaos really ran.
fn assert_chaos_fired() {
    let stats = fault::stats();
    for site in [Site::Read, Site::Write, Site::ServerCall, Site::ClientCall] {
        let s = stats.iter().find(|s| s.site == site).unwrap();
        assert!(s.reached > 0, "{site:?} never reached: {stats:?}");
    }
    assert!(
        stats.iter().map(|s| s.fired).sum::<u64>() > 0,
        "no fault fired: {stats:?}"
    );
}

/// With `CHAOS_TRACE` set, prints a line of the run's timeline: the
/// nemesis' faults and each KV operation's outcome, at virtual times.
fn trace(line: std::fmt::Arguments<'_>) {
    if std::env::var_os("CHAOS_TRACE").is_some() {
        eprintln!("[{:?}] {line}", rt::now());
    }
}

/// Which nodes the nemesis faults.
#[derive(Clone, Copy, PartialEq)]
enum Target {
    /// Any node, any fault.
    Any,
    /// Node 0 only (the KV's primary), with a fault that takes it away from
    /// the clients every round: a crash, a power loss, a drain, isolation,
    /// or a cut from the clients.
    Primary,
}

/// `rounds` seeded faults, one at a time, each held for a while and then
/// healed: crashes and restarts, power losses, graceful shutdowns,
/// partitions between nodes and between clients and nodes, isolation and
/// latency. All faults are healed when it returns.
async fn nemesis(
    cluster: &Cluster,
    clients: &[compio_sim::machine::Machine],
    rounds: u32,
    target: Target,
) {
    for _ in 0..rounds {
        rt::sleep(ms(draw(200..800))).await;
        let node = match target {
            Target::Any => &cluster[draw(0..NODES as u64) as usize],
            Target::Primary => &cluster[0],
        };
        let other = &cluster[(node.index() + 1 + draw(0..NODES as u64 - 1) as usize) % NODES];
        let hold = ms(draw(200..1500));
        let fault = match target {
            Target::Any => draw(0..8),
            Target::Primary => [0, 1, 2, 4, 5][draw(0..5) as usize],
        };
        trace(format_args!(
            "nemesis: fault {fault} on node {} (other {}) for {hold:?}",
            node.index(),
            other.index()
        ));
        match fault {
            0 => {
                node.kill();
                rt::sleep(hold).await;
                node.restart();
            }
            1 => {
                node.power_off();
                rt::sleep(hold).await;
                node.power_on();
            }
            2 => {
                // A graceful drain (GOAWAY), then a fresh boot.
                let _ = node.shutdown(hold).await;
                node.restart();
            }
            3 => {
                cluster.partition(node, other);
                rt::sleep(hold).await;
            }
            4 => {
                cluster.isolate(node);
                rt::sleep(hold).await;
            }
            5 => {
                cluster.isolate_from_clients(node);
                rt::sleep(hold).await;
            }
            6 if !clients.is_empty() => {
                let client = clients[draw(0..clients.len() as u64) as usize];
                cluster.partition(client, node);
                rt::sleep(hold).await;
            }
            _ => {
                cluster.add_latency(node, other, ms(draw(10..300)));
                rt::sleep(hold).await;
            }
        }
        trace(format_args!("nemesis: heal"));
        cluster.heal_all();
        if !node.is_up() {
            node.restart();
        }
    }
    for node in cluster.nodes() {
        if !node.is_up() {
            node.restart();
        }
    }
}

// ---------------------------------------------------------------------------
// A replicated KV: node 0 is the primary, which applies writes to its disk
// and copies them to the other nodes before it answers. Every node takes
// client calls and forwards them to the primary. Values are unique, and the
// primary applies each at most once, so a retried write is idempotent.

#[derive(Clone, PartialEq, prost::Message)]
struct Kv {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(uint64, optional, tag = "2")]
    value: Option<u64>,
}

type KvCodec = ProstCodec<Kv, Kv>;

/// A node's disk: it outlives crashes and power losses (each write is
/// synced before the node answers).
#[derive(Default)]
struct Disk {
    map: BTreeMap<String, u64>,
    /// The values the primary applied, so a retried write applies once.
    applied: BTreeSet<u64>,
}

type Disks = Rc<Vec<RefCell<Disk>>>;

struct KvService {
    index: usize,
    disks: Disks,
    /// The primary's channels to the other nodes; another node's channel to
    /// the primary.
    peers: Vec<Option<Channel>>,
}

impl NamedService for KvService {
    const NAME: &'static str = "chaos.Kv";
}

impl KvService {
    async fn put(&self, kv: Kv, deadline: Option<std::time::Instant>) -> Result<Kv, Status> {
        let value = kv
            .value
            .ok_or_else(|| Status::invalid_argument("no value"))?;
        {
            let mut disk = self.disks[0].borrow_mut();
            if disk.applied.insert(value) {
                disk.map.insert(kv.key.clone(), value);
            }
        }
        // Copy it to the other nodes, at most until the deadline. A copy
        // that fails is fine: reads go to the primary.
        let copies = self.peers.iter().flatten().map(|peer| {
            let mut request = Request::new(kv.clone());
            if let Some(deadline) = deadline {
                request.set_timeout(deadline.saturating_duration_since(rt::now()));
            }
            let client = Client::new(peer.clone());
            async move {
                let _ = client
                    .unary(request, "/chaos.Kv/Copy", KvCodec::default())
                    .await;
            }
        });
        futures_util::future::join_all(copies).await;
        Ok(kv)
    }

    async fn forward(
        &self,
        kv: Kv,
        path: &str,
        deadline: Option<std::time::Instant>,
    ) -> Result<Kv, Status> {
        let primary = self.peers[0].clone().expect("a backup knows the primary");
        let mut request = Request::new(kv);
        if let Some(deadline) = deadline {
            request.set_timeout(deadline.saturating_duration_since(rt::now()));
        }
        Ok(Client::new(primary)
            .unary(request, path, KvCodec::default())
            .await?
            .into_inner())
    }
}

impl Service for KvService {
    async fn call(&self, call: Call) -> Status {
        let path = call.path().to_owned();
        Grpc::new(KvCodec::default())
            .unary(call, |request: Request<Kv>| async move {
                let deadline = request.deadline();
                let kv = request.into_inner();
                let answer = match (path.as_str(), self.index) {
                    ("/chaos.Kv/Put", 0) => self.put(kv, deadline).await?,
                    ("/chaos.Kv/Get", 0) => Kv {
                        value: self.disks[0].borrow().map.get(&kv.key).copied(),
                        key: kv.key,
                    },
                    ("/chaos.Kv/Copy", _) => {
                        // Copies of one key may arrive out of order; the
                        // backups are not read, so last-arrived wins.
                        let value = kv.value.unwrap_or_default();
                        self.disks[self.index]
                            .borrow_mut()
                            .map
                            .insert(kv.key.clone(), value);
                        kv
                    }
                    ("/chaos.Kv/Put" | "/chaos.Kv/Get", _) => {
                        self.forward(kv, &path, deadline).await?
                    }
                    _ => return Err(Status::unimplemented(path.clone())),
                };
                Ok(Response::new(answer))
            })
            .await
    }
}

async fn kv_cluster(transport: &Transport) -> (Cluster, Disks) {
    let disks: Disks = Rc::new((0..NODES).map(|_| RefCell::default()).collect());
    let cluster = Cluster::builder()
        .nodes(NODES)
        .name("kv")
        .port(PORT)
        .start({
            let (disks, transport) = (disks.clone(), transport.clone());
            move |node: NodeCx| {
                let (disks, transport) = (disks.clone(), transport.clone());
                async move {
                    let index = node.index();
                    // The primary talks to every backup; a backup to the
                    // primary only.
                    let peers = (0..NODES)
                        .map(|peer| {
                            let wanted = if index == 0 { peer != 0 } else { peer == 0 };
                            wanted.then(|| transport.channel(peer, RETRY))
                        })
                        .collect();
                    transport.serve().add_service(KvService {
                        index,
                        disks,
                        peers,
                    })
                }
            }
        })
        .await
        .unwrap();
    (cluster, disks)
}

type KvHistory = RpcHistory<KvOp<String, u64>, KvRet<u64>>;

/// One seeded KV operation through `channel`, recorded in `history`.
/// Whether the operation completed.
async fn kv_op(
    history: &KvHistory,
    client: u64,
    node: usize,
    channel: &Channel,
    next_value: &Cell<u64>,
) -> bool {
    let start = rt::now();
    let key = ["a", "b", "c"][draw(0..3) as usize].to_owned();
    let stub = Client::new(channel.clone());
    let timeout = ms(draw(300..3000));
    let (op, result) = if draw(0..2) == 0 {
        next_value.set(next_value.get() + 1);
        let value = next_value.get();
        let mut request = Request::new(Kv {
            key: key.clone(),
            value: Some(value),
        });
        request.set_timeout(timeout);
        let call = stub.unary(request, "/chaos.Kv/Put", KvCodec::default());
        let result = history
            .call(client, KvOp::Write(key, value), call, |_| KvRet::Write)
            .await
            .map(drop);
        ("put", result)
    } else {
        let mut request = Request::new(Kv {
            key: key.clone(),
            value: None,
        });
        request.set_timeout(timeout);
        let call = stub.unary(request, "/chaos.Kv/Get", KvCodec::default());
        let result = history
            .call(client, KvOp::Read(key), call, |r| {
                KvRet::Read(r.get_ref().value)
            })
            .await
            .map(drop);
        ("get", result)
    };
    trace(format_args!(
        "client {client} {op} via node {node} ({timeout:?}): {:?} after {:?}",
        result
            .as_ref()
            .map_err(|s| (s.code(), s.message().to_owned())),
        rt::now() - start
    ));
    result.is_ok()
}

/// When the nemesis healed its last fault: `None` while it runs.
type Healed = Rc<Cell<Option<Instant>>>;

/// How long after the last fault heals every client must have made
/// progress again. A channel that saw many failed dials waits out its
/// reconnect backoff first (gRPC's: up to 120 s), so this is generous.
const RECOVERY: Duration = Duration::from_secs(180);

/// Whether a client is done: the nemesis healed everything, and either the
/// client made `wanted` successes since, or `RECOVERY` ran out (which the
/// test then reports).
fn done(healed: &Healed, since_heal: u32, wanted: u32) -> bool {
    match healed.get() {
        None => false,
        Some(at) => since_heal >= wanted || rt::now() - at > RECOVERY,
    }
}

const KV_CLIENTS: u64 = 4;
/// The operations each client must complete once every fault healed.
const KV_AFTER_HEAL: u32 = 3;

/// Clients on machines of their own run KV operations through random nodes
/// while the nemesis and chaos run; one client crashes partway. The
/// history must stay linearizable, and once the nemesis healed every fault
/// each surviving client must complete operations again (chaos still on).
///
/// Progress during the faults isn't required: the nemesis may keep the
/// primary down or cut off for most of the run, and channels then fail
/// calls fast while they wait out their reconnect backoff.
async fn kv_under_chaos(transport: Transport, tls: bool, target: Target) {
    let (cluster, disks) = kv_cluster(&transport).await;
    let history = KvHistory::new();
    let next_value = Rc::new(Cell::new(0u64));
    let healed = Healed::default();
    arm_chaos(tls);

    let clients: Vec<_> = (0..KV_CLIENTS)
        .map(|client| {
            let (history, next_value, transport, healed) = (
                history.clone(),
                next_value.clone(),
                transport.clone(),
                healed.clone(),
            );
            cluster.spawn_client(format!("client-{client}"), async move {
                let channels: Vec<_> = (0..NODES)
                    .map(|node| {
                        let config = if client % 2 == 0 { RETRY } else { HEDGE_READS };
                        transport.channel(node, config)
                    })
                    .collect();
                let mut since_heal = 0;
                while !done(&healed, since_heal, KV_AFTER_HEAL) {
                    let node = draw(0..NODES as u64) as usize;
                    let was_healed = healed.get().is_some();
                    if kv_op(&history, client, node, &channels[node], &next_value).await
                        && was_healed
                    {
                        since_heal += 1;
                    }
                    rt::sleep(ms(draw(50..350))).await;
                }
                since_heal
            })
        })
        .collect();
    let machines: Vec<_> = clients.iter().map(|c| c.machine()).collect();

    // The last client crashes partway: its call in flight stays open.
    let crashed = clients.last().unwrap().process();
    rt::spawn(async move {
        rt::sleep(ms(draw(500..4000))).await;
        compio_sim::process::kill(crashed);
    })
    .detach();

    nemesis(&cluster, &machines, 8, target).await;
    healed.set(Some(rt::now()));
    trace(format_args!("all faults healed"));
    for (i, client) in clients
        .into_iter()
        .take(KV_CLIENTS as usize - 1)
        .enumerate()
    {
        let since_heal = client.join().await;
        assert_eq!(
            since_heal, KV_AFTER_HEAL,
            "client {i} completed {since_heal} operations in the {RECOVERY:?} after every \
             fault healed (replay with CHAOS_TRACE=1 for the timeline)"
        );
    }

    if let Err(violation) = history.check_kv() {
        panic!(
            "not linearizable: {violation}\n{:#?}",
            history.inner().entries()
        );
    }
    assert_chaos_fired();

    // With every fault healed and chaos off, the KV serves again, and a
    // read sees the primary's disk.
    fault::clear();
    let channel = transport.channel(1, RETRY);
    for key in ["a", "b", "c"] {
        let want = disks[0].borrow().map.get(key).copied();
        let got = eventually(|| async {
            let mut request = Request::new(Kv {
                key: key.into(),
                value: None,
            });
            request.set_timeout(Duration::from_secs(2));
            Client::new(channel.clone())
                .unary(request, "/chaos.Kv/Get", KvCodec::default())
                .await
        })
        .await;
        assert_eq!(got.into_inner().value, want, "key {key}");
    }
}

/// Retries `f` until it succeeds, for up to a minute of virtual time.
async fn eventually<T, F, Fut>(f: F) -> T
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, Status>>,
{
    let mut last = None;
    for _ in 0..60 {
        match f().await {
            Ok(value) => return value,
            Err(status) => last = Some(status),
        }
        rt::sleep(Duration::from_secs(1)).await;
    }
    panic!("never recovered: {last:?}");
}

#[test]
fn a_replicated_kv_stays_linearizable_under_chaos() {
    rt::test(|| kv_under_chaos(Transport::Plain, false, Target::Any));
}

#[test]
fn a_replicated_kv_over_tls_stays_linearizable_under_chaos() {
    rt::test(|| kv_under_chaos(Transport::Tls(Rc::new(Pki::new())), true, Target::Any));
}

/// #172: every round takes the primary away from the clients, so calls
/// fail (fast, in reconnect backoff) for most of the run. The history
/// stays linearizable, and the clients make progress again once the
/// faults heal. This is what seeds 239 and 985 drew before compio-sim 0.4,
/// pinned so that every seed tests it.
#[test]
fn a_kv_whose_primary_keeps_failing_recovers_once_healed() {
    rt::test(|| kv_under_chaos(Transport::Plain, false, Target::Primary));
}

// ---------------------------------------------------------------------------
// Streams: bidi echoes and server streams, numbered messages, checked on
// both sides.

#[derive(Clone, PartialEq, prost::Message)]
struct Numbered {
    /// The stream the message belongs to.
    #[prost(uint64, tag = "1")]
    stream: u64,
    /// Its place in the stream, from 0.
    #[prost(uint64, tag = "2")]
    seq: u64,
    /// For a server stream's request: how many messages to send.
    #[prost(uint64, tag = "3")]
    count: u64,
}

type StreamCodec = ProstCodec<Numbered, Numbered>;

/// Invariant violations, from either side.
type Violations = Rc<RefCell<Vec<String>>>;

/// Checks one side's view of a stream: `got` holds the messages in order
/// of arrival. They must all belong to `stream`, and be 0, 1, 2, ...: a
/// gapless prefix without duplicates. With `complete`, all `want` of them.
fn check_stream(
    violations: &Violations,
    side: &str,
    stream: u64,
    got: &[Numbered],
    want: u64,
    complete: bool,
) {
    let mut bad = Vec::new();
    for (i, m) in got.iter().enumerate() {
        if m.stream != stream {
            bad.push(format!("message {i} belongs to stream {}", m.stream));
        }
        if m.seq != i as u64 {
            bad.push(format!("message {i} has seq {}", m.seq));
        }
    }
    if got.len() as u64 > want {
        bad.push(format!("{} messages, more than the {want} sent", got.len()));
    }
    if complete && got.len() as u64 != want {
        bad.push(format!("ended OK with {} of {want} messages", got.len()));
    }
    if !bad.is_empty() {
        violations
            .borrow_mut()
            .push(format!("{side} stream {stream}: {}", bad.join("; ")));
    }
}

struct StreamService {
    violations: Violations,
}

impl NamedService for StreamService {
    const NAME: &'static str = "chaos.Stream";
}

impl Service for StreamService {
    async fn call(&self, call: Call) -> Status {
        let violations = self.violations.clone();
        match call.path() {
            // Echoes each message, and checks what arrived once the
            // request stream ends, cleanly or not.
            "/chaos.Stream/Echo" => {
                Grpc::new(StreamCodec::default())
                    .streaming(call, |request: Request<Streaming<Numbered>>| async move {
                        let mut seen: Vec<Numbered> = Vec::new();
                        let echoes = request.into_inner().map(move |m| {
                            if let Ok(m) = &m {
                                seen.push(m.clone());
                                // `count` carries how many the client
                                // sends in all.
                                let n = m.count;
                                check_stream(&violations, "server", m.stream, &seen, n, false);
                            }
                            m.map(|mut m| {
                                m.count = 0;
                                m
                            })
                        });
                        Ok(Response::new(echoes))
                    })
                    .await
            }
            // Sends `count` numbered messages, with small pauses.
            "/chaos.Stream/Count" => {
                Grpc::new(StreamCodec::default())
                    .server_streaming(call, |request: Request<Numbered>| async move {
                        let ask = request.into_inner();
                        let messages = futures_util::stream::unfold(0u64, move |seq| async move {
                            if seq == ask.count {
                                return None;
                            }
                            if draw(0..4) == 0 {
                                rt::sleep(ms(draw(1..50))).await;
                            }
                            let m = Numbered {
                                stream: ask.stream,
                                seq,
                                count: 0,
                            };
                            Some((Ok::<_, Status>(m), seq + 1))
                        });
                        Ok(Response::new(messages))
                    })
                    .await
            }
            path => Status::unimplemented(path.to_owned()),
        }
    }
}

/// The deadline of each stream; a stream must end by then plus `SLACK`
/// (chaos may make the timer that ends it up to a second late).
const STREAM_DEADLINE: Duration = Duration::from_secs(10);
const SLACK: Duration = Duration::from_secs(5);

/// Reads `response` to its end: the messages, and how the stream ended.
async fn drain(
    response: Result<Response<Streaming<Numbered>>, Status>,
) -> (Vec<Numbered>, Result<(), Status>) {
    let mut got = Vec::new();
    let mut streaming = match response {
        Ok(response) => response.into_inner(),
        Err(status) => return (got, Err(status)),
    };
    loop {
        match streaming.message().await {
            Ok(Some(m)) => got.push(m),
            Ok(None) => return (got, Ok(())),
            Err(status) => return (got, Err(status)),
        }
    }
}

/// One bidi stream of `n` messages, sent with seeded pauses.
async fn echo(
    client: &Client<Channel>,
    stream: u64,
    n: u64,
) -> (Vec<Numbered>, Result<(), Status>) {
    let messages = futures_util::stream::unfold(0u64, move |seq| async move {
        if seq == n {
            return None;
        }
        if draw(0..3) == 0 {
            rt::sleep(ms(draw(1..100))).await;
        }
        Some((
            Numbered {
                stream,
                seq,
                count: n,
            },
            seq + 1,
        ))
    });
    let mut request = Request::new(messages);
    request.set_timeout(STREAM_DEADLINE);
    let response = client
        .streaming(request, "/chaos.Stream/Echo", StreamCodec::default())
        .await;
    drain(response).await
}

/// One server stream of `n` messages.
async fn count(
    client: &Client<Channel>,
    stream: u64,
    n: u64,
) -> (Vec<Numbered>, Result<(), Status>) {
    let mut request = Request::new(Numbered {
        stream,
        seq: 0,
        count: n,
    });
    request.set_timeout(STREAM_DEADLINE);
    let response = client
        .server_streaming(request, "/chaos.Stream/Count", StreamCodec::default())
        .await;
    drain(response).await
}

#[derive(Default)]
struct StreamTally {
    ok: u32,
    failed: u32,
}

const STREAM_CLIENTS: u64 = 3;
/// The streams each client must end OK once every fault healed.
const STREAMS_AFTER_HEAL: u32 = 2;

#[test]
fn streams_deliver_gapless_prefixes_under_chaos() {
    rt::test(|| async {
        let violations = Violations::default();
        let cluster = Cluster::builder()
            .nodes(NODES)
            .name("kv")
            .port(PORT)
            .start({
                let violations = violations.clone();
                move |_: NodeCx| {
                    let violations = violations.clone();
                    async move { Server::builder().add_service(StreamService { violations }) }
                }
            })
            .await
            .unwrap();
        arm_chaos(false);
        let tally = Rc::new(RefCell::new(StreamTally::default()));
        let healed = Healed::default();

        let clients: Vec<_> = (0..STREAM_CLIENTS)
            .map(|client| {
                let (violations, tally, healed) =
                    (violations.clone(), tally.clone(), healed.clone());
                cluster.spawn_client(format!("client-{client}"), async move {
                    let channels: Vec<_> = (0..NODES)
                        .map(|node| Transport::Plain.channel(node, RETRY))
                        .collect();
                    let (mut i, mut since_heal) = (0, 0);
                    while !done(&healed, since_heal, STREAMS_AFTER_HEAL) {
                        let stream = client * 100_000 + i;
                        i += 1;
                        let was_healed = healed.get().is_some();
                        let stub = Client::new(channels[draw(0..NODES as u64) as usize].clone());
                        let n = draw(1..60);
                        let bidi = draw(0..2) == 0;
                        let side = if bidi { "echo client" } else { "count client" };
                        let run = async {
                            if bidi {
                                echo(&stub, stream, n).await
                            } else {
                                count(&stub, stream, n).await
                            }
                        };
                        match rt::timeout(STREAM_DEADLINE + SLACK, run).await {
                            Err(_) => violations
                                .borrow_mut()
                                .push(format!("{side} stream {stream} hung past its deadline")),
                            Ok((got, end)) => {
                                check_stream(&violations, side, stream, &got, n, end.is_ok());
                                let mut tally = tally.borrow_mut();
                                match end {
                                    Ok(()) => {
                                        tally.ok += 1;
                                        if was_healed {
                                            since_heal += 1;
                                        }
                                    }
                                    Err(status) => {
                                        tally.failed += 1;
                                        // A stream fails with a status a
                                        // healthy client can see under
                                        // faults, never an internal one of
                                        // its own making.
                                        if !matches!(
                                            status.code(),
                                            Code::Unavailable
                                                | Code::DeadlineExceeded
                                                | Code::Cancelled
                                                | Code::Internal
                                                | Code::Unknown
                                        ) {
                                            violations.borrow_mut().push(format!(
                                                "{side} stream {stream} ended {status:?}"
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                        rt::sleep(ms(draw(0..200))).await;
                    }
                    since_heal
                })
            })
            .collect();
        let machines: Vec<_> = clients.iter().map(|c| c.machine()).collect();
        nemesis(&cluster, &machines, 8, Target::Any).await;
        healed.set(Some(rt::now()));
        let mut recovered = Vec::new();
        for client in clients {
            recovered.push(client.join().await);
        }

        let violations = violations.borrow();
        assert!(violations.is_empty(), "{violations:#?}");
        // Every client ended streams OK again once the faults healed.
        assert!(
            recovered.iter().all(|&n| n == STREAMS_AFTER_HEAL),
            "streams ended OK per client in the {RECOVERY:?} after every fault healed: \
             {recovered:?}"
        );
        let tally = tally.borrow();
        assert!(tally.ok + tally.failed > 0);
        assert_chaos_fired();
    });
}
