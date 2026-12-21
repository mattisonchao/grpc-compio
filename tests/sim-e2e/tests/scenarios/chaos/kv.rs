use super::*;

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
