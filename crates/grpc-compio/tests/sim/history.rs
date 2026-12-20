//! `rt::sim::history`: RPC histories checked for linearizability, and the
//! `unsent` mark that lets a failed call out of them.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use compio_sim::linearizability::{KvOp, KvRet};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::sim::fault::{self, Fault, Rule, Site};
use grpc_compio::rt::sim::history::{RpcHistory, is_unsent};
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

use crate::cluster::{router, who};

#[test]
fn only_a_call_that_never_left_the_client_is_unsent() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();

        // The client's own fault: the call never went out.
        fault::inject(
            Rule::new(Site::ClientCall, Fault::Status(Status::unavailable("no"))).times(1),
        )
        .unwrap();
        let unsent = who(&channel).await.unwrap_err();
        assert!(is_unsent(&unsent));
        assert!(is_unsent(&unsent.clone()));
        // Rebuilt from its parts, it is a new status: unmarked, and looks the
        // same.
        let rebuilt = Status::new(unsent.code(), unsent.message());
        assert!(!is_unsent(&rebuilt));
        assert_eq!(format!("{unsent:?}"), format!("{rebuilt:?}"));

        // The same status from the server crossed the wire: it reached one.
        fault::inject(
            Rule::new(Site::ServerCall, Fault::Status(Status::unavailable("no"))).times(1),
        )
        .unwrap();
        let answered = who(&channel).await.unwrap_err();
        assert_eq!(answered.code(), Code::Unavailable);
        assert!(!is_unsent(&answered));
        // So did a call whose stream the server reset.
        fault::inject(Rule::new(Site::ServerCall, Fault::Reset(8)).times(1)).unwrap();
        assert!(!is_unsent(&who(&channel).await.unwrap_err()));

        // A node that is down refuses the connection: nothing went out.
        cluster[0].kill();
        let refused = who(&cluster[0].channel()).await.unwrap_err();
        assert!(is_unsent(&refused), "{refused:?}");
    });
}

#[test]
fn calls_complete_fail_out_or_stay_open() {
    rt::test(|| async {
        let history: RpcHistory<KvOp<&str, u64>, KvRet<u64>> = RpcHistory::default();
        assert!(history.is_empty());
        let shared = history.clone();
        let ok = async { Ok::<_, Status>(()) };
        shared
            .call(1, KvOp::Write("x", 1), ok, |_| KvRet::Write)
            .await
            .unwrap();
        // A call that never went out fails out of the history.
        let never = async {
            let cluster = Cluster::builder()
                .nodes(1)
                .name("gone")
                .start(router)
                .await
                .unwrap();
            cluster[0].kill();
            who(&cluster[0].channel()).await.map(|_| ())
        };
        assert!(
            history
                .call(2, KvOp::Write("x", 2), never, |_| KvRet::Write)
                .await
                .is_err()
        );
        // One that may have reached a server stays open.
        let maybe = async { Err::<(), _>(Status::unavailable("lost")) };
        assert!(
            history
                .call(3, KvOp::Write("x", 3), maybe, |_| KvRet::Write)
                .await
                .is_err()
        );

        let entries = history.inner().entries();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].ret, Some(KvRet::Write));
        assert_eq!(entries[1].ret, None);
        // The call that failed out is gone from it.
        assert_eq!(history.len(), 2);
        assert!(format!("{history:?}").starts_with("RpcHistory"));
        history.check_kv().unwrap();
        history
            .check(compio_sim::linearizability::Register::<&str, u64>::new(
                None,
            ))
            .unwrap();
    });
}

/// One message for every KV call: the key, and the value written or read.
#[derive(Clone, PartialEq, prost::Message)]
struct Kv {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(uint64, optional, tag = "2")]
    value: Option<u64>,
}

type ServerCodec = ProstCodec<Kv, Kv>;

/// The store: on node 0, outside its process, as a disk would be, so a
/// crash loses nothing it acknowledged.
type Store = Rc<RefCell<BTreeMap<String, u64>>>;

/// A KV node: node 0 applies calls to the store, the others forward them
/// to node 0. With `stale`, the others also answer reads from what they
/// last saw go through them: a broken service the checker must catch.
struct KvService {
    store: Option<Store>,
    next: Option<Channel>,
    cache: Option<RefCell<BTreeMap<String, u64>>>,
}

impl NamedService for KvService {
    const NAME: &'static str = "kv.Kv";
}

impl Service for KvService {
    async fn call(&self, call: Call) -> Status {
        let put = call.path() == "/kv.Kv/Put";
        Grpc::new(ServerCodec::default())
            .unary(call, |request: Request<Kv>| async move {
                let deadline = request.deadline();
                let kv = request.into_inner();
                if let Some(store) = &self.store {
                    let mut store = store.borrow_mut();
                    let value = match (put, kv.value) {
                        (true, Some(value)) => {
                            store.insert(kv.key.clone(), value);
                            Some(value)
                        }
                        _ => store.get(&kv.key).copied(),
                    };
                    return Ok(Response::new(Kv { key: kv.key, value }));
                }
                if let (false, Some(cache)) = (put, &self.cache)
                    && let Some(&value) = cache.borrow().get(&kv.key)
                {
                    return Ok(Response::new(Kv {
                        key: kv.key,
                        value: Some(value),
                    }));
                }
                let next = self.next.clone().expect("a proxy forwards");
                let mut forward = Request::new(kv);
                if let Some(deadline) = deadline {
                    forward.set_timeout(deadline.saturating_duration_since(rt::now()));
                }
                let path = if put { "/kv.Kv/Put" } else { "/kv.Kv/Get" };
                let answer = Client::new(next)
                    .unary(forward, path, ServerCodec::default())
                    .await?
                    .into_inner();
                if let (Some(cache), Some(value)) = (&self.cache, answer.value) {
                    cache.borrow_mut().insert(answer.key.clone(), value);
                }
                Ok(Response::new(answer))
            })
            .await
    }
}

async fn kv_cluster(stale: bool) -> Cluster {
    let store: Store = Rc::default();
    Cluster::builder()
        .nodes(3)
        .name("kv")
        .start(move |node: NodeCx| {
            let store = store.clone();
            async move {
                let leader = node.index() == 0;
                let service = KvService {
                    store: leader.then_some(store),
                    next: (!leader).then(|| {
                        Endpoint::try_from(node.peer_uri(0).unwrap())
                            .unwrap()
                            .connect_lazy()
                    }),
                    cache: (stale && !leader).then(RefCell::default),
                };
                Server::builder().add_service(service)
            }
        })
        .await
        .unwrap()
}

type KvHistory = RpcHistory<KvOp<String, u64>, KvRet<u64>>;

async fn put(
    history: &KvHistory,
    client: u64,
    channel: &Channel,
    key: &str,
    value: u64,
) -> Result<(), Status> {
    let mut request = Request::new(Kv {
        key: key.into(),
        value: Some(value),
    });
    request.set_timeout(Duration::from_secs(2));
    let client_stub = Client::new(channel.clone());
    let call = client_stub.unary(request, "/kv.Kv/Put", ServerCodec::default());
    history
        .call(client, KvOp::Write(key.into(), value), call, |_| {
            KvRet::Write
        })
        .await
        .map(drop)
}

async fn get(
    history: &KvHistory,
    client: u64,
    channel: &Channel,
    key: &str,
) -> Result<Option<u64>, Status> {
    let mut request = Request::new(Kv {
        key: key.into(),
        value: None,
    });
    request.set_timeout(Duration::from_secs(2));
    let client_stub = Client::new(channel.clone());
    let call = client_stub.unary(request, "/kv.Kv/Get", ServerCodec::default());
    history
        .call(client, KvOp::Read(key.into()), call, |r| {
            KvRet::Read(r.get_ref().value)
        })
        .await
        .map(|r| r.into_inner().value)
}

/// #123's acceptance: three clients write unique values and read through
/// every node, while proxies crash and restart, the network partitions and
/// chaos faults hit every RPC site. The history stays linearizable.
#[test]
fn a_kv_stays_linearizable_under_crashes_partitions_and_chaos() {
    rt::test(|| async {
        let cluster = kv_cluster(false).await;
        let history = KvHistory::new();
        fault::chaos(0.05).unwrap();
        let next_value = Rc::new(std::cell::Cell::new(0u64));
        let clients: Vec<_> = (0..3u64)
            .map(|client| {
                let (history, next_value) = (history.clone(), next_value.clone());
                let channels: Vec<_> = cluster.nodes().iter().map(|n| n.channel()).collect();
                rt::spawn(async move {
                    for _ in 0..40 {
                        let channel = &channels[compio_sim::rand::range(0..3) as usize];
                        let key = ["a", "b"][compio_sim::rand::range(0..2) as usize];
                        if compio_sim::rand::range(0..2) == 0 {
                            next_value.set(next_value.get() + 1);
                            let _ = put(&history, client, channel, key, next_value.get()).await;
                        } else {
                            let _ = get(&history, client, channel, key).await;
                        }
                        rt::sleep(Duration::from_millis(compio_sim::rand::range(0..200))).await;
                    }
                })
            })
            .collect();
        // Faults while the clients run.
        for round in 0..4 {
            rt::sleep(Duration::from_secs(1)).await;
            let proxy = &cluster[1 + round % 2];
            match round {
                0 | 2 => {
                    proxy.kill();
                    rt::sleep(Duration::from_millis(500)).await;
                    proxy.restart();
                }
                _ => {
                    cluster.partition(proxy, &cluster[0]);
                    rt::sleep(Duration::from_millis(800)).await;
                    cluster.heal_all();
                }
            }
        }
        for client in clients {
            client.await.unwrap();
        }
        history.check_kv().unwrap();
        // Enough of it completed for the check to mean something.
        let entries = history.inner().entries();
        let completed = entries.iter().filter(|e| e.ret.is_some()).count();
        assert!(
            completed >= 40,
            "{completed} of {} completed",
            entries.len()
        );
    });
}

/// The checker catches a KV whose proxies answer reads from a stale cache.
#[test]
fn a_kv_with_stale_reads_fails_the_check() {
    rt::test(|| async {
        let cluster = kv_cluster(true).await;
        let history = KvHistory::new();
        let (one, two) = (cluster[1].channel(), cluster[2].channel());
        put(&history, 1, &one, "x", 1).await.unwrap();
        put(&history, 2, &two, "x", 2).await.unwrap();
        // Node 1 saw x = 1 go through, and answers that: stale.
        assert_eq!(get(&history, 1, &one, "x").await.unwrap(), Some(1));
        let violation = history.check_kv().unwrap_err();
        assert!(
            violation.to_string().contains("not linearizable"),
            "{violation}"
        );
    });
}
