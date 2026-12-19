//! Client-side core routing: a `CoreAwareChannel` sends each call to the
//! port of the core that owns its route key, so the server runs it where it
//! arrives, with no hop between cores. The server's redirect stays the
//! fallback.
//!
//! On compio every core is a thread with its own runtime; under the
//! deterministic runtime every core is a task in one simulation. Each core
//! listens on a shared address and on its own core port. The route-key
//! function each core runs counts the calls that arrived on a core that
//! doesn't own their key: the hops.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::client::{CoreAwareChannel, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{BucketPlacement, CoreGroup, CoreId, HashPlacement, Placement};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{ListenerOptions, Server};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// Who answered: `core/thread`.
    #[prost(string, tag = "1")]
    text: String,
    #[prost(int64, tag = "2")]
    value: i64,
}

type Codec = ProstCodec<Msg, Msg>;

/// The test service, built on each core; every answer names that core.
struct Shard {
    core: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

fn who(core: u32) -> String {
    let thread = std::thread::current().name().unwrap_or("?").to_owned();
    format!("{core}/{thread}")
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        let mut grpc = Grpc::new(Codec::default());
        match call.method() {
            "/test.Shard/Where" => {
                grpc.unary(call, move |req| async move {
                    Ok(Response::new(Msg {
                        text: who(core),
                        value: req.into_inner().value,
                    }))
                })
                .await
            }
            "/test.Shard/Echo" => {
                grpc.streaming(call, move |req| async move {
                    let s: Streaming<Msg> = req.into_inner();
                    Ok(Response::new(s.map(move |m| {
                        m.map(|m| Msg {
                            text: who(core),
                            ..m
                        })
                    })))
                })
                .await
            }
            "/test.Shard/Peer" => {
                // The client's port: which of its connections the call
                // came on.
                let port = call.remote_addr().map_or(0, |a| i64::from(a.port()));
                grpc.streaming(call, move |req| async move {
                    let s: Streaming<Msg> = req.into_inner();
                    Ok(Response::new(s.map(move |m| {
                        m.map(|_| Msg {
                            text: who(core),
                            value: port,
                        })
                    })))
                })
                .await
            }
            "/test.Shard/Authority" => {
                // The authority the call named, from the core it reached.
                let authority = call.authority().unwrap_or("-").to_owned();
                grpc.unary(call, move |_req| async move {
                    Ok(Response::new(Msg {
                        text: format!("{core}/{authority}"),
                        value: 0,
                    }))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// A shutdown signal that crosses threads.
#[derive(Default)]
struct Stop {
    fired: AtomicBool,
    waiters: Mutex<Vec<Waker>>,
}

impl Stop {
    fn fire(&self) {
        self.fired.store(true, Ordering::SeqCst);
        for waker in std::mem::take(&mut *self.waiters.lock().unwrap()) {
            waker.wake();
        }
    }

    async fn wait(self: Arc<Self>) {
        std::future::poll_fn(|cx| {
            self.waiters.lock().unwrap().push(cx.waker().clone());
            if self.fired.load(Ordering::SeqCst) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// The route key: the `shard-id` header.
fn shard_id(_method: &str, metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

#[cfg(not(grpc_compio_sim))]
type Runner = std::thread::JoinHandle<()>;
#[cfg(grpc_compio_sim)]
type Runner = rt::JoinHandle<()>;

type MakePlacement = Arc<dyn Fn() -> Arc<dyn Placement> + Send + Sync>;

/// `n` cores, each with a shared address and, unless `core_ports` is off,
/// its own core port.
struct Cluster {
    group: CoreGroup,
    addrs: Vec<SocketAddr>,
    hops: Arc<AtomicUsize>,
    keyed: Arc<AtomicUsize>,
    stops: Vec<Arc<Stop>>,
    runners: Vec<Runner>,
}

/// Where a cluster's cores listen: core 0's shared address, and each
/// core's own port, when a test restarts a server where it was; and each
/// connection's stream limit.
#[derive(Default, Clone)]
struct Bind {
    shared: Option<SocketAddr>,
    ports: Option<Vec<u16>>,
    max_streams: Option<u32>,
}

impl Cluster {
    async fn start(n: u32, placement: MakePlacement, core_ports: bool) -> Self {
        Cluster::start_at(n, placement, core_ports, Bind::default()).await
    }

    async fn start_at(n: u32, placement: MakePlacement, core_ports: bool, bind: Bind) -> Self {
        let group = CoreGroup::new(n);
        let all = group.clone();
        let hops = Arc::new(AtomicUsize::new(0));
        let keyed = Arc::new(AtomicUsize::new(0));
        let mut slots = Vec::new();
        let mut stops = Vec::new();
        let mut runners = Vec::new();
        for core in 0..n {
            let slot = Arc::new(Mutex::new(None));
            let stop = Arc::new(Stop::default());
            let (group, placement, counts) = (
                group.clone(),
                placement.clone(),
                (hops.clone(), keyed.clone()),
            );
            let (slot2, stop2) = (slot.clone(), stop.clone());
            let shared = match bind.shared {
                Some(addr) if core == 0 => addr,
                _ => "127.0.0.1:0".parse().unwrap(),
            };
            let port =
                core_ports.then(|| bind.ports.as_ref().map_or(0, |ports| ports[core as usize]));
            let serve = move || {
                let listen = (shared, port, bind.max_streams);
                serve_core(core, group, placement, listen, counts, slot2, stop2)
            };
            #[cfg(not(grpc_compio_sim))]
            let runner = std::thread::Builder::new()
                .name(format!("core-{core}"))
                .spawn(move || rt::block_on(serve()))
                .unwrap();
            #[cfg(grpc_compio_sim)]
            let runner = rt::spawn(serve());
            slots.push(slot);
            stops.push(stop);
            runners.push(runner);
        }
        let mut addrs = Vec::new();
        for slot in slots {
            loop {
                if let Some(addr) = *slot.lock().unwrap() {
                    addrs.push(addr);
                    break;
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        }
        // Each server records its core port as it starts serving.
        while core_ports && group.ids().any(|id| group.core_port(id).is_none()) {
            rt::sleep(Duration::from_millis(1)).await;
        }
        Cluster {
            group: all,
            addrs,
            hops,
            keyed,
            stops,
            runners,
        }
    }

    async fn hashed(n: u32) -> Self {
        Cluster::start(
            n,
            Arc::new(move || Arc::new(HashPlacement::new(n)) as Arc<dyn Placement>),
            true,
        )
        .await
    }

    /// A core-aware channel that knows only core 0's shared address.
    fn channel(&self) -> CoreAwareChannel {
        let endpoint = Endpoint::from_shared(format!("http://{}", self.addrs[0])).unwrap();
        CoreAwareChannel::new(endpoint, shard_id)
    }

    fn hops(&self) -> usize {
        self.hops.load(Ordering::SeqCst)
    }

    async fn stop(self) {
        for stop in &self.stops {
            stop.fire();
        }
        for runner in self.runners {
            #[cfg(not(grpc_compio_sim))]
            {
                while !runner.is_finished() {
                    rt::sleep(Duration::from_millis(1)).await;
                }
                runner.join().unwrap();
            }
            #[cfg(grpc_compio_sim)]
            runner.await.unwrap();
        }
        self.group.close();
    }
}

async fn serve_core(
    core: u32,
    group: CoreGroup,
    placement: MakePlacement,
    (shared, core_port, max_streams): (SocketAddr, Option<u16>, Option<u32>),
    (hops, keyed): (Arc<AtomicUsize>, Arc<AtomicUsize>),
    slot: Arc<Mutex<Option<SocketAddr>>>,
    stop: Arc<Stop>,
) {
    // A restart binds the ports the cluster had: wait for them.
    let options = || match core_port {
        Some(port) => ListenerOptions::new().core_port(port),
        None => ListenerOptions::new(),
    };
    let listener = crate::common::rebind_with(shared, options).await;
    assert_eq!(listener.core_addr().is_some(), core_port.is_some());
    *slot.lock().unwrap() = Some(listener.local_addr().unwrap());
    let me = CoreId::new(core);
    let placement = placement();
    let key = {
        let placement = placement.clone();
        move |method: &str, metadata: &MetadataMap| {
            let key = shard_id(method, metadata)?;
            keyed.fetch_add(1, Ordering::SeqCst);
            if placement.core_of(key).is_some_and(|owner| owner != me) {
                hops.fetch_add(1, Ordering::SeqCst);
            }
            Some(key)
        }
    };
    let mut server = Server::builder()
        .core_group(&group, me)
        .route_by(placement, key)
        .max_concurrent_streams(max_streams);
    server
        .add_service(Shard { core })
        .serve_with_listener(listener, stop.wait())
        .await
        .unwrap();
}

fn keyed<T>(message: T, key: u64) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

/// Checks a `core/thread` answer came from `core`, on its own thread on
/// compio.
fn assert_from(text: &str, core: CoreId) {
    let (answered, thread) = text.split_once('/').unwrap();
    assert_eq!(answered, core.to_string(), "answered by {text}");
    if cfg!(not(grpc_compio_sim)) {
        assert_eq!(thread, format!("core-{core}"), "answered by {text}");
    }
}

async fn where_is<S: GrpcService>(c: &Client<S>, key: u64) -> String {
    let reply = c
        .unary(
            keyed(Msg::default(), key),
            "/test.Shard/Where",
            Codec::default(),
        )
        .await
        .unwrap();
    reply.into_inner().text
}

/// The authority the server saw for a call with key `key`, and the core it
/// reached.
async fn authority_seen(
    c: &Client<CoreAwareChannel>,
    key: u64,
    authority: Option<&str>,
) -> (CoreId, String) {
    let mut req = keyed(Msg::default(), key);
    if let Some(authority) = authority {
        req.set_authority(authority.parse().unwrap());
    }
    let reply = c
        .unary(req, "/test.Shard/Authority", Codec::default())
        .await
        .unwrap();
    let text = reply.into_inner().text;
    let (core, authority) = text.split_once('/').unwrap();
    (CoreId::new(core.parse().unwrap()), authority.to_owned())
}

#[test]
fn core_ports_keep_the_channel_authority() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n).await;
        let placement = HashPlacement::new(n);
        let shared = cluster.addrs[0].to_string();

        // Calls straight to a core's port still name the shared address.
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        for key in 0..12 {
            let (core, authority) = authority_seen(&client, key, None).await;
            assert_eq!(core, placement.core(key));
            assert_eq!(authority, shared);
        }
        drop(client);
        drop(channel);

        // The channel's default authority and a call's own reach every core.
        let endpoint = Endpoint::from_shared(format!("http://{}", cluster.addrs[0]))
            .unwrap()
            .authority("shards.example".parse().unwrap());
        let channel = CoreAwareChannel::new(endpoint, shard_id);
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        for key in 0..12 {
            let (core, authority) = authority_seen(&client, key, None).await;
            assert_eq!(core, placement.core(key));
            assert_eq!(authority, "shards.example");
            let (core, authority) = authority_seen(&client, key, Some("one.example:1")).await;
            assert_eq!(core, placement.core(key));
            assert_eq!(authority, "one.example:1");
        }
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn calls_go_straight_to_the_owner_core() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n).await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        for key in 0..64 {
            let owner = placement.core(key);
            assert_eq!(channel.core_of(key), Some(owner));
            assert_from(&where_is(&client, key).await, owner);
        }
        assert_eq!(cluster.keyed.load(Ordering::SeqCst), 64);
        assert_eq!(cluster.hops(), 0, "every call arrived on its owner");
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn streams_go_straight_to_the_owner_core() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n).await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        for key in 0..6 {
            let owner = placement.core(key);
            let messages = futures_util::stream::iter((0..3).map(|value| Msg {
                text: String::new(),
                value,
            }));
            let replies = client
                .streaming(keyed(messages, key), "/test.Shard/Echo", Codec::default())
                .await
                .unwrap();
            let mut replies = replies.into_inner();
            let mut values = Vec::new();
            while let Some(reply) = replies.message().await.unwrap() {
                assert_from(&reply.text, owner);
                values.push(reply.value);
            }
            assert_eq!(values, [0, 1, 2]);
        }
        assert_eq!(cluster.hops(), 0);
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn first_calls_before_the_placement_is_known_are_redirected() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n).await;
        let channel = cluster.channel();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        // No `ready`: the first call goes to core 0's shared port while the
        // placement is fetched, and core 0 redirects it if need be.
        let away = (0..)
            .find(|&k| placement.core(k) != CoreId::new(0))
            .unwrap();
        assert_from(&where_is(&client, away).await, placement.core(away));
        rt::timeout(Duration::from_secs(10), async {
            while channel.core_of(away).is_none() {
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the placement was fetched");
        let before = cluster.hops();
        for key in 0..32 {
            assert_from(&where_is(&client, key).await, placement.core(key));
        }
        assert_eq!(
            cluster.hops(),
            before,
            "no hops once the placement is known"
        );
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn without_core_ports_the_server_redirects() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::start(
            n,
            Arc::new(move || Arc::new(HashPlacement::new(n)) as Arc<dyn Placement>),
            false,
        )
        .await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        for key in 0..16 {
            assert_eq!(channel.core_of(key), None);
            assert_from(&where_is(&client, key).await, placement.core(key));
        }
        // Every call landed on core 0 and was redirected when core 0
        // doesn't own it.
        let away = (0..16)
            .filter(|&k| placement.core(k) != CoreId::new(0))
            .count();
        assert_eq!(cluster.hops(), away);
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

/// A placement only the server can compute.
struct Custom(HashPlacement);

impl Placement for Custom {
    fn core_of(&self, key: u64) -> Option<CoreId> {
        self.0.core_of(key)
    }
}

#[test]
fn custom_placement_goes_through_the_shared_port() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start(
            n,
            Arc::new(move || Arc::new(Custom(HashPlacement::new(n))) as Arc<dyn Placement>),
            true,
        )
        .await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        for key in 0..8 {
            assert_eq!(channel.core_of(key), None);
            assert_from(&where_is(&client, key).await, placement.core(key));
        }
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn a_moved_bucket_is_learned_from_the_redirect_stamp() {
    rt::test(|| async {
        let n = 2;
        // Every core shares one table.
        let buckets = BucketPlacement::new(n, 16);
        let shared = buckets.clone();
        let cluster = Cluster::start(
            n,
            Arc::new(move || Arc::new(shared.clone()) as Arc<dyn Placement>),
            true,
        )
        .await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let key = 5;
        let old = buckets.core(key);
        assert_eq!(channel.core_of(key), Some(old));
        assert_from(&where_is(&client, key).await, old);
        assert_eq!(cluster.hops(), 0);

        // The application moves the key's bucket to the other core.
        let new = CoreId::new(1 - old.get());
        let bucket = buckets.table().bucket_of(key);
        buckets.reassign([(bucket, new)]);
        // The channel still sends it to the old core, which redirects it
        // and stamps the answer with the new version.
        assert_from(&where_is(&client, key).await, new);
        assert_eq!(cluster.hops(), 1);
        rt::timeout(Duration::from_secs(10), async {
            while channel.core_of(key) != Some(new) {
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the channel fetched the new placement");
        for _ in 0..8 {
            assert_from(&where_is(&client, key).await, new);
        }
        assert_eq!(cluster.hops(), 1, "straight to the new owner");
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn calls_without_a_key_go_to_the_shared_port() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2).await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let reply = client
            .unary(
                Request::new(Msg::default()),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        // It ran where it arrived: core 0, whose address the channel has.
        assert_from(&reply.into_inner().text, CoreId::new(0));
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

#[test]
fn group_reports_core_ports_while_serving() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2).await;
        // The ports appear once each server is serving.
        rt::timeout(Duration::from_secs(10), async {
            while cluster
                .group
                .ids()
                .any(|id| cluster.group.core_port(id).is_none())
            {
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let ports: Vec<_> = cluster
            .group
            .ids()
            .map(|id| cluster.group.core_port(id))
            .collect();
        assert_ne!(ports[0], ports[1]);
        let group = cluster.group.clone();
        cluster.stop().await;
        assert!(group.ids().all(|id| group.core_port(id).is_none()));
    });
}

#[test]
fn state_follows_the_shared_port() {
    use grpc_compio::client::ConnectivityState;
    rt::test(|| async {
        let cluster = Cluster::hashed(2).await;
        let channel = cluster.channel();
        assert_eq!(channel.state(false), ConnectivityState::Idle);
        rt::timeout(Duration::from_secs(10), async {
            let mut state = channel.state(true);
            while state != ConnectivityState::Ready {
                state = channel.wait_for_state_change(state).await;
            }
        })
        .await
        .unwrap();
        // Asking to connect also fetched the placement.
        rt::timeout(Duration::from_secs(10), async {
            while channel.core_of(0).is_none() {
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        drop(channel);
        cluster.stop().await;
    });
}

// Restarts: the channel learns a server that came back different.

/// `where_is`, waiting for the server through a restart.
async fn where_is_patient<S: GrpcService>(c: &Client<S>, key: u64) -> String {
    let mut request = keyed(Msg::default(), key);
    request.set_wait_for_ready(true);
    request.set_timeout(Duration::from_secs(10));
    let reply = c
        .unary(request, "/test.Shard/Where", Codec::default())
        .await
        .unwrap();
    reply.into_inner().text
}

/// Calls every key until a whole round takes no hop (the channel has
/// learned the server), then checks one more round lands every call on
/// its owner.
async fn until_direct<S: GrpcService>(
    client: &Client<S>,
    cluster: &Cluster,
    owner: impl Fn(u64) -> CoreId,
    keys: std::ops::Range<u64>,
) {
    rt::timeout(Duration::from_secs(20), async {
        loop {
            let before = cluster.hops();
            for key in keys.clone() {
                where_is_patient(client, key).await;
            }
            if cluster.hops() == before {
                return;
            }
            rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the channel learned the restarted server");
    let before = cluster.hops();
    for key in keys {
        assert_from(&where_is_patient(client, key).await, owner(key));
    }
    assert_eq!(cluster.hops(), before, "every call straight to its owner");
}

fn hash(n: u32) -> MakePlacement {
    Arc::new(move || Arc::new(HashPlacement::new(n)) as Arc<dyn Placement>)
}

fn core_ports(cluster: &Cluster) -> Vec<u16> {
    cluster
        .group
        .ids()
        .map(|id| cluster.group.core_port(id).unwrap())
        .collect()
}

#[test]
fn a_restart_with_more_cores_is_learned() {
    rt::test(|| async {
        let first = Cluster::hashed(2).await;
        let shared = first.addrs[0];
        let channel = first.channel();
        let client = Client::new(channel.clone());
        until_direct(&client, &first, |k| HashPlacement::new(2).core(k), 0..16).await;
        first.stop().await;
        let bind = Bind {
            shared: Some(shared),
            ..Bind::default()
        };
        let second = Cluster::start_at(3, hash(3), true, bind).await;
        until_direct(&client, &second, |k| HashPlacement::new(3).core(k), 0..16).await;
        assert!(
            (0..16).all(|k| channel.core_of(k) == Some(HashPlacement::new(3).core(k))),
            "routes by the new placement: {channel:?}, owners {:?}",
            (0..16).map(|k| (k, channel.core_of(k))).collect::<Vec<_>>()
        );
        drop(client);
        drop(channel);
        second.stop().await;
    });
}

#[test]
fn a_restart_with_moved_core_ports_is_learned() {
    rt::test(|| async {
        let first = Cluster::hashed(2).await;
        let shared = first.addrs[0];
        let old_ports = core_ports(&first);
        let channel = first.channel();
        let client = Client::new(channel.clone());
        until_direct(&client, &first, |k| HashPlacement::new(2).core(k), 0..16).await;
        first.stop().await;
        // The same placement, on new core ports: the old ones are closed.
        let bind = Bind {
            shared: Some(shared),
            ..Bind::default()
        };
        let second = Cluster::start_at(2, hash(2), true, bind).await;
        assert_ne!(core_ports(&second), old_ports);
        // A reconnect lands on the core whose port it dials: once the
        // channel has the new ports, no call hops.
        until_direct(&client, &second, |k| HashPlacement::new(2).core(k), 0..16).await;
        drop(client);
        drop(channel);
        second.stop().await;
    });
}

#[test]
fn a_restart_with_an_older_bucket_table_is_learned() {
    rt::test(|| async {
        let n = 2;
        let buckets = BucketPlacement::new(n, 16);
        let shared_table = buckets.clone();
        let first = Cluster::start(
            n,
            Arc::new(move || Arc::new(shared_table.clone()) as Arc<dyn Placement>),
            true,
        )
        .await;
        let shared = first.addrs[0];
        let ports = core_ports(&first);
        let channel = first.channel();
        let client = Client::new(channel.clone());
        // Move every bucket to the other core: the table is at a newer
        // version, and the channel learns it.
        let table = buckets.table();
        let moved: Vec<_> = (0..table.buckets())
            .map(|b| (b, CoreId::new(1 - table.owner(b).get())))
            .collect();
        buckets.reassign(moved);
        let moved_table = buckets.table();
        until_direct(&client, &first, |k| moved_table.core(k), 0..16).await;
        first.stop().await;
        // The server comes back on the same ports with a fresh table: an
        // older version, with every bucket back where it started.
        let fresh = BucketPlacement::new(n, 16);
        let fresh_table = fresh.table();
        let bind = Bind {
            shared: Some(shared),
            ports: Some(ports),
            ..Bind::default()
        };
        let second = Cluster::start_at(
            n,
            Arc::new(move || Arc::new(fresh.clone()) as Arc<dyn Placement>),
            true,
            bind,
        )
        .await;
        until_direct(&client, &second, |k| fresh_table.core(k), 0..16).await;
        drop(client);
        drop(channel);
        second.stop().await;
    });
}

/// Opens a `Peer` stream with route key `key` and leaves it open: the
/// answer (who, the client port it came on) and the call, to end it by
/// dropping.
async fn hold<S: GrpcService>(c: &Client<S>, key: u64) -> ((String, u16), Streaming<Msg>) {
    let first = futures_util::stream::once(std::future::ready(Msg::default()));
    let open = first.chain(futures_util::stream::pending());
    let reply = c
        .streaming(keyed(open, key), "/test.Shard/Peer", Codec::default())
        .await
        .unwrap();
    let mut replies = reply.into_inner();
    let msg = replies.message().await.unwrap().unwrap();
    ((msg.text, u16::try_from(msg.value).unwrap()), replies)
}

/// A whole `Peer` call: who answered, and the client port it came on.
async fn peer<S: GrpcService>(c: &Client<S>, key: u64) -> (String, u16) {
    hold(c, key).await.0
}

#[test]
fn a_core_takes_calls_over_a_group_of_connections() {
    rt::test(|| async {
        let n = 2;
        let bind = Bind {
            max_streams: Some(4),
            ..Bind::default()
        };
        let cluster = Cluster::start_at(n, hash(n), true, bind).await;
        let channel = cluster.channel().connections_per_core(3);
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        let key = 7;
        let owner = placement.core(key);

        // Twelve calls held open to one core: up to 4 streams on each
        // connection, so a group of 3. Each new connection opens once the
        // others are busy (3 of 4 streams).
        let mut held = Vec::new();
        let mut ports = std::collections::BTreeMap::<u16, usize>::new();
        for _ in 0..12 {
            let ((who, port), call) = hold(&client, key).await;
            assert_from(&who, owner);
            *ports.entry(port).or_default() += 1;
            held.push(call);
        }
        assert_eq!(ports.len(), 3, "three connections: {ports:?}");
        assert!(ports.values().all(|&n| n == 4), "{ports:?}");
        assert_eq!(cluster.hops(), 0, "all on the owner core, no hop");

        // With nothing open, calls take the connections in turn.
        drop(held);
        rt::sleep(Duration::from_millis(50)).await;
        let mut turns = std::collections::BTreeSet::new();
        for _ in 0..6 {
            let (who, port) = peer(&client, key).await;
            assert_from(&who, owner);
            turns.insert(port);
        }
        assert_eq!(turns.len(), 3, "in turn: {turns:?}");

        // Extra connections close after 30 s idle (virtual time under the
        // simulator): calls are back on one.
        if cfg!(grpc_compio_sim) {
            rt::sleep(Duration::from_secs(31)).await;
            let mut left = std::collections::BTreeSet::new();
            for _ in 0..4 {
                left.insert(peer(&client, key).await.1);
            }
            assert_eq!(left.len(), 1, "the extras idled out: {left:?}");
        }
        assert_eq!(cluster.hops(), 0);
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}

/// Shutting down a core-aware channel ends a stream open on a core port
/// with CANCELLED, as every later call, and lets the server stop.
#[test]
fn shutdown_cancels_calls_on_every_port_for_good() {
    use grpc_compio::client::ConnectivityState;
    rt::test(|| async {
        let cluster = Cluster::hashed(2).await;
        let channel = cluster.channel();
        channel.ready().await.unwrap();
        assert!(channel.core_of(0).is_some(), "key 0 goes to a core port");
        let stream = channel
            .call("/test.Shard/Echo", keyed((), 0), 1024)
            .await
            .unwrap();
        stream.send_message(bytes::Bytes::new()).await.unwrap();
        assert!(stream.message().await.unwrap().is_some());
        let reading = rt::spawn(async move { stream.message().await });
        rt::sleep(Duration::from_millis(20)).await;
        channel.shutdown();
        let read = rt::timeout(Duration::from_secs(3), reading)
            .await
            .expect("the read ends promptly")
            .unwrap();
        assert_eq!(read.unwrap_err().code(), grpc_compio::Code::Cancelled);
        for key in [Some(0), Some(1), None] {
            let request = match key {
                Some(key) => keyed((), key),
                None => Request::new(()),
            };
            let later = channel.call("/test.Shard/Where", request, 1024).await;
            assert_eq!(
                later.map(drop).unwrap_err().code(),
                grpc_compio::Code::Cancelled
            );
        }
        assert_eq!(channel.state(true), ConnectivityState::Shutdown);
        assert!(channel.ready().await.is_err());
        rt::timeout(Duration::from_secs(10), cluster.stop())
            .await
            .expect("the server stops");
    });
}

/// Counts the calls it opens and, with a hook, the responses they read.
#[derive(Default)]
struct Counting {
    opened: std::rc::Rc<std::cell::Cell<u32>>,
    read: std::rc::Rc<std::cell::Cell<u32>>,
}

struct CountReads(std::rc::Rc<std::cell::Cell<u32>>);

impl grpc_compio::service::CallHook for CountReads {
    fn on_response(&self, message: bytes::Bytes) -> Result<bytes::Bytes, Status> {
        self.0.set(self.0.get() + 1);
        Ok(message)
    }
}

impl grpc_compio::service::ClientLayer for Counting {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: grpc_compio::service::ClientNext<'_>,
    ) -> Result<grpc_compio::client::ClientStream, Status> {
        self.opened.set(self.opened.get() + 1);
        let stream = next.run(path, request).await?;
        stream.hook(CountReads(self.read.clone()));
        Ok(stream)
    }
}

/// A layered core-aware channel runs its layers once per call, on the
/// calling core, and the calls still go straight to their owner core.
#[test]
fn layers_wrap_core_aware_calls() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n).await;
        let counting = Counting::default();
        let (opened, read) = (counting.opened.clone(), counting.read.clone());
        let channel = cluster.channel().layer(counting);
        channel.ready().await.unwrap();
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(n);
        for key in 0..16 {
            assert_from(&where_is(&client, key).await, placement.core(key));
        }
        assert_eq!(opened.get(), 16);
        assert_eq!(read.get(), 16);
        assert_eq!(cluster.hops(), 0, "every call arrived on its owner");
        drop(client);
        drop(channel);
        cluster.stop().await;
    });
}
