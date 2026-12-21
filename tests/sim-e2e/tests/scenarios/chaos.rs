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

mod kv;
mod streams;
