//! Server-side core routing: each call runs on the core that owns its route
//! key, whichever core accepted it.
//!
//! On compio every core is a thread with its own runtime and listener; under
//! the deterministic runtime every core is a task in one simulation. Each
//! core listens on its own address, so a test picks the accepting core by
//! the address it connects to.

use crate::common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use common::{connect, framed_msg, read_answer, request};
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{CoreGroup, CoreId, HashPlacement, Placement};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// Who answered: `core/thread`.
    #[prost(string, tag = "1")]
    text: String,
    #[prost(int64, tag = "2")]
    value: i64,
    #[prost(bytes = "vec", tag = "3")]
    pad: Vec<u8>,
}

fn msg(value: i64) -> Msg {
    Msg {
        value,
        ..Msg::default()
    }
}

type Codec = ProstCodec<Msg, Msg>;

/// The test service, built on each core; every answer names that core.
struct Shard {
    core: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

/// The answering core and thread.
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
                        pad: Vec::new(),
                    }))
                })
                .await
            }
            "/test.Shard/Sleep" => {
                grpc.unary(call, |_req| async {
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(msg(0)))
                })
                .await
            }
            "/test.Shard/Ticks" => {
                grpc.server_streaming(call, move |_req| async move {
                    let ticks = futures_util::stream::unfold(0, move |i| async move {
                        rt::sleep(Duration::from_millis(5)).await;
                        Some((
                            Ok(Msg {
                                text: who(core),
                                value: i,
                                pad: Vec::new(),
                            }),
                            i + 1,
                        ))
                    });
                    Ok(Response::new(Box::pin(ticks)))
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
            "/test.Shard/Sum" => {
                grpc.client_streaming(call, move |req| async move {
                    let mut s: Streaming<Msg> = req.into_inner();
                    let mut sum = 0;
                    while let Some(m) = s.message().await? {
                        sum += m.value;
                    }
                    Ok(Response::new(Msg {
                        text: who(core),
                        value: sum,
                        pad: Vec::new(),
                    }))
                })
                .await
            }
            // Reads nothing for a while, then drains: answers with the
            // message count, and the bytes buffered while it waited.
            "/test.Shard/Hold" => {
                grpc.client_streaming(call, move |req| async move {
                    let mut s: Streaming<Msg> = req.into_inner();
                    rt::sleep(Duration::from_millis(300)).await;
                    let buffered = s.buffered_bytes();
                    let mut read = 0;
                    while s.message().await?.is_some() {
                        read += 1;
                    }
                    Ok(Response::new(Msg {
                        text: format!("{core}/{buffered}"),
                        value: read,
                        pad: Vec::new(),
                    }))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Every call any core's observer saw end: the core, the method and the
/// code.
type Log = Arc<Mutex<Vec<(u32, String, Code)>>>;

struct Recorder {
    core: u32,
    log: Log,
}

struct Span {
    core: u32,
    method: String,
    log: Log,
}

impl CallObserver for Recorder {
    type Span = Span;
    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        Span {
            core: self.core,
            method: call.method().to_owned(),
            log: self.log.clone(),
        }
    }
}

impl CallSpan for Span {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.log
            .lock()
            .unwrap()
            .push((self.core, self.method, status.code()));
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

type Placements = Arc<dyn Fn(CoreId) -> Arc<dyn Placement> + Send + Sync>;

/// The route key: the `shard-id` header.
fn shard_id(_method: &str, metadata: &grpc_compio::metadata::MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

#[cfg(not(grpc_compio_sim))]
type Runner = std::thread::JoinHandle<()>;
#[cfg(grpc_compio_sim)]
type Runner = rt::JoinHandle<()>;

/// `n` cores, each serving on its own address with its own view of the
/// placement.
struct Cluster {
    group: CoreGroup,
    addrs: Vec<SocketAddr>,
    log: Log,
    stops: Vec<Arc<Stop>>,
    runners: Vec<Option<Runner>>,
}

impl Cluster {
    async fn start(n: u32, placements: Placements, configure: fn(Server) -> Server) -> Self {
        let group = CoreGroup::new(n);
        let log = Log::default();
        let mut slots = Vec::new();
        let mut stops = Vec::new();
        let mut runners = Vec::new();
        for core in 0..n {
            let slot = Arc::new(Mutex::new(None));
            let stop = Arc::new(Stop::default());
            let (group, log, placements) = (group.clone(), log.clone(), placements.clone());
            let (slot2, stop2) = (slot.clone(), stop.clone());
            let make = move || serve_core(core, group, placements, configure, log, slot2, stop2);
            #[cfg(not(grpc_compio_sim))]
            let runner = std::thread::Builder::new()
                .name(format!("core-{core}"))
                .spawn(move || rt::block_on(make()))
                .unwrap();
            #[cfg(grpc_compio_sim)]
            let runner = rt::spawn(make());
            slots.push(slot);
            stops.push(stop);
            runners.push(Some(runner));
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
        Cluster {
            group,
            addrs,
            log,
            stops,
            runners,
        }
    }

    /// A cluster routing by hash.
    async fn hashed(n: u32, configure: fn(Server) -> Server) -> Self {
        Cluster::start(
            n,
            Arc::new(move |_| Arc::new(HashPlacement::new(n)) as Arc<dyn Placement>),
            configure,
        )
        .await
    }

    fn client(&self, core: u32) -> Client<Channel> {
        let endpoint =
            Endpoint::from_shared(format!("http://{}", self.addrs[core as usize])).unwrap();
        Client::new(endpoint.connect_lazy())
    }

    /// The calls to `method` the observers saw end.
    fn ended(&self, method: &str) -> Vec<(u32, Code)> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, m, _)| m == method)
            .map(|&(core, _, code)| (core, code))
            .collect()
    }

    /// Waits until `count` calls to `method` have ended.
    async fn settled(&self, method: &str, count: usize) -> Vec<(u32, Code)> {
        rt::timeout(Duration::from_secs(10), async {
            loop {
                let ended = self.ended(method);
                if ended.len() >= count {
                    return ended;
                }
                rt::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("calls did not end")
    }

    /// Stops core `core`'s server and waits for it.
    async fn stop_core(&mut self, core: u32) {
        self.stops[core as usize].fire();
        let runner = self.runners[core as usize].take().unwrap();
        #[cfg(not(grpc_compio_sim))]
        {
            // Join off this core, so its runtime keeps going meanwhile.
            while !runner.is_finished() {
                rt::sleep(Duration::from_millis(1)).await;
            }
            runner.join().unwrap();
        }
        #[cfg(grpc_compio_sim)]
        runner.await.unwrap();
    }

    async fn stop(mut self) {
        for core in 0..self.runners.len() as u32 {
            if self.runners[core as usize].is_some() {
                self.stop_core(core).await;
            }
        }
        self.group.close();
    }
}

async fn serve_core(
    core: u32,
    group: CoreGroup,
    placements: Placements,
    configure: fn(Server) -> Server,
    log: Log,
    slot: Arc<Mutex<Option<SocketAddr>>>,
    stop: Arc<Stop>,
) {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    *slot.lock().unwrap() = Some(listener.local_addr().unwrap());
    let id = CoreId::new(core);
    let mut server = configure(Server::builder())
        .observer(Recorder { core, log })
        .core_group(&group, id)
        .route_by(placements(id), shard_id);
    server
        .add_service(Shard { core })
        .serve_with_listener(listener, stop.wait())
        .await
        .unwrap();
}

fn plain(server: Server) -> Server {
    server
}

/// A key `placement` puts on `core`.
fn key_on(placement: &HashPlacement, core: u32) -> u64 {
    (0..)
        .find(|&k| placement.core(k) == CoreId::new(core))
        .unwrap()
}

fn keyed<T>(message: T, key: u64) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

/// Checks a `core/thread` answer came from `core`, on its own thread on
/// compio.
fn assert_from(text: &str, core: u32) {
    let (answered, thread) = text.split_once('/').unwrap();
    assert_eq!(answered, core.to_string(), "answered by {text}");
    if cfg!(not(grpc_compio_sim)) {
        assert_eq!(thread, format!("core-{core}"), "answered by {text}");
    }
}

async fn where_is(c: &Client<Channel>, key: Option<u64>) -> Result<String, Status> {
    let req = match key {
        Some(key) => keyed(msg(0), key),
        None => Request::new(msg(0)),
    };
    let reply = c.unary(req, "/test.Shard/Where", Codec::default()).await?;
    Ok(reply.into_inner().text)
}

#[test]
fn owned_call_runs_where_it_arrives() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for core in 0..n {
            let c = cluster.client(core);
            let text = where_is(&c, Some(key_on(&placement, core))).await.unwrap();
            assert_from(&text, core);
            // No key: runs where it arrived, too.
            assert_from(&where_is(&c, None).await.unwrap(), core);
            c.inner().close();
        }
        let ended = cluster.settled("/test.Shard/Where", 2 * n as usize).await;
        for core in 0..n {
            let on_core = ended.iter().filter(|(c, _)| *c == core).count();
            assert_eq!(on_core, 2, "{ended:?}");
        }
        cluster.stop().await;
    });
}

#[test]
fn call_on_the_wrong_core_is_redirected() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let c = cluster.client(accepting);
            for owner in 0..n {
                let text = where_is(&c, Some(key_on(&placement, owner))).await.unwrap();
                assert_from(&text, owner);
            }
            c.inner().close();
        }
        // Each call was observed once, on its owner core.
        let ended = cluster.settled("/test.Shard/Where", (n * n) as usize).await;
        assert_eq!(ended.len(), (n * n) as usize);
        for core in 0..n {
            let on_core: Vec<_> = ended.iter().filter(|(c, _)| *c == core).collect();
            assert_eq!(on_core.len(), n as usize, "{ended:?}");
            assert!(on_core.iter().all(|(_, code)| *code == Code::Ok));
        }
        cluster.stop().await;
    });
}

#[test]
fn deadline_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = key_on(&HashPlacement::new(2), 1);
        let c = cluster.client(0);
        // Connect first: the deadline is about the call across the hop, and
        // a dial that outlasts it under load would end the call before the
        // server saw it.
        c.inner().ready().await.unwrap();
        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_millis(100));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_secs(5));
        let ended = cluster.settled("/test.Shard/Sleep", 1).await;
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].0, 1, "ended on the owner core");
        assert!(
            matches!(ended[0].1, Code::DeadlineExceeded | Code::Cancelled),
            "{ended:?}"
        );
        // The server's own cap on deadlines applies across the hop too.
        c.inner().close();
        cluster.stop().await;

        fn capped(server: Server) -> Server {
            server.timeout(Duration::from_millis(50))
        }
        let cluster = Cluster::hashed(2, capped).await;
        let c = cluster.client(0);
        let err = c
            .unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(
            cluster.settled("/test.Shard/Sleep", 1).await,
            [(1, Code::DeadlineExceeded)]
        );
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn cancellation_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = key_on(&HashPlacement::new(2), 1);
        let c = cluster.client(0);
        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        let mut ticks = resp.into_inner();
        for i in 0..3 {
            let tick = ticks.message().await.unwrap().unwrap();
            assert_eq!(tick.value, i);
            assert_from(&tick.text, 1);
        }
        drop(ticks);
        assert_eq!(
            cluster.settled("/test.Shard/Ticks", 1).await,
            [(1, Code::Cancelled)]
        );
        // The connection carries on.
        assert_from(&where_is(&c, Some(key)).await.unwrap(), 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn streaming_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = key_on(&HashPlacement::new(2), 1);
        let c = cluster.client(0);

        let input = futures_util::stream::iter((1..=20).map(msg));
        let reply = c
            .client_streaming(keyed(input, key), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.value, 210);
        assert_from(&reply.text, 1);

        let input = futures_util::stream::iter((0..50).map(msg));
        let mut echoes = c
            .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut n = 0;
        while let Some(echo) = echoes.message().await.unwrap() {
            assert_eq!(echo.value, n);
            assert_from(&echo.text, 1);
            n += 1;
        }
        assert_eq!(n, 50);

        let ended = cluster.settled("/test.Shard/Echo", 1).await;
        assert_eq!(ended, [(1, Code::Ok)]);
        assert_eq!(cluster.ended("/test.Shard/Sum"), [(1, Code::Ok)]);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn flow_control_across_the_hop() {
    // The owner core gives window back only as its handler reads, as for a
    // local call: a handler that doesn't read holds about one stream window,
    // and the rest arrives once it does.
    const WINDOW: u32 = 64 * 1024;
    fn small_window(server: Server) -> Server {
        server
            .initial_stream_window_size(WINDOW)
            .initial_connection_window_size(16 * WINDOW)
    }
    rt::test(|| async {
        let cluster = Cluster::hashed(2, small_window).await;
        let key = key_on(&HashPlacement::new(2), 1).to_string();
        let h2 = connect(cluster.addrs[0]).await;
        let mut send = h2.clone().ready().await.unwrap();
        let (response, mut tx) = send
            .send_request(request("/test.Shard/Hold", &[("shard-id", &key)]), false)
            .unwrap();
        let messages = 256;
        let pusher = rt::spawn(async move {
            for i in 0..messages {
                let m = framed_msg(&Msg {
                    value: i,
                    pad: vec![7; 4096],
                    ..Msg::default()
                });
                tx.reserve_capacity(m.len());
                std::future::poll_fn(|cx| tx.poll_capacity(cx)).await;
                tx.send_data(m, false).unwrap();
            }
            tx.send_data(Bytes::new(), true).unwrap();
        });
        let answer = read_answer(response).await;
        pusher.await.unwrap();
        assert_eq!(answer.code(), Code::Ok);
        let reply = &answer.decoded::<Msg>()[0];
        assert_eq!(reply.value, messages);
        let (core, buffered) = reply.text.split_once('/').unwrap();
        assert_eq!(core, "1");
        let buffered: usize = buffered.parse().unwrap();
        assert!(
            buffered <= WINDOW as usize + 16 * 1024,
            "buffered {buffered} bytes while the handler didn't read"
        );
        drop(h2);
        cluster.stop().await;
    });
}

#[test]
fn many_concurrent_calls_spread_over_cores() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let clients: Vec<_> = (0..n).map(|core| cluster.client(core)).collect();
        let calls = 200u64;
        let replies = futures_util::future::join_all((0..calls).map(|key| {
            let c = &clients[(key % n as u64) as usize];
            async move {
                let req = keyed(msg(key as i64), key);
                let reply = c
                    .unary(req, "/test.Shard/Where", Codec::default())
                    .await
                    .unwrap()
                    .into_inner();
                (key, reply)
            }
        }))
        .await;
        let mut per_core: HashMap<u32, usize> = HashMap::new();
        for (key, reply) in replies {
            assert_eq!(reply.value, key as i64);
            let owner = placement.core(key).get();
            assert_from(&reply.text, owner);
            *per_core.entry(owner).or_default() += 1;
        }
        let ended = cluster.settled("/test.Shard/Where", calls as usize).await;
        for core in 0..n {
            let seen = ended.iter().filter(|(c, _)| *c == core).count();
            assert_eq!(seen, per_core.get(&core).copied().unwrap_or(0));
        }
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

/// A custom placement over a shared table of owners. Core `stale`'s view
/// answers `lag` lookups with `wrong` before it catches up with the table.
struct Table {
    owners: Mutex<HashMap<u64, CoreId>>,
    stale: CoreId,
    wrong: CoreId,
    lag: AtomicU32,
}

struct View {
    table: Arc<Table>,
    me: CoreId,
}

impl Placement for View {
    fn core_of(&self, key: u64) -> Option<CoreId> {
        let table = &self.table;
        // The table's lock also orders the lag countdown.
        let owners = table.owners.lock().unwrap();
        if self.me == table.stale {
            let lag = table.lag.load(Ordering::SeqCst);
            if lag > 0 {
                table.lag.store(lag - 1, Ordering::SeqCst);
                return Some(table.wrong);
            }
        }
        owners.get(&key).copied()
    }
}

fn views(table: &Arc<Table>) -> Placements {
    let table = table.clone();
    Arc::new(move |me| {
        Arc::new(View {
            table: table.clone(),
            me,
        }) as Arc<dyn Placement>
    })
}

#[test]
fn stale_owner_bounces_the_call_back() {
    rt::test(|| async {
        // Core 0 still thinks core 1 owns key 7, which moved to core 2.
        let table = Arc::new(Table {
            owners: Mutex::new(HashMap::from([(7, CoreId::new(2))])),
            stale: CoreId::new(0),
            wrong: CoreId::new(1),
            lag: AtomicU32::new(1),
        });
        let cluster = Cluster::start(3, views(&table), plain).await;
        let c = cluster.client(0);
        assert_from(&where_is(&c, Some(7)).await.unwrap(), 2);
        assert_eq!(table.lag.load(Ordering::SeqCst), 0);
        // Core 1 gave it back without running it.
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(2, Code::Ok)]
        );

        // Stale for longer than the retries: the call fails, unrun.
        table.lag.store(100, Ordering::SeqCst);
        let err = where_is(&c, Some(7)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(table.lag.load(Ordering::SeqCst) < 100);
        assert_eq!(cluster.ended("/test.Shard/Where").len(), 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn moving_placement_under_load() {
    rt::test(|| async {
        // Keys move between cores 1..n, never to core 0, so no call may run
        // on core 0, which accepts half of them.
        let n = 4;
        let keys = 8u64;
        let table = Arc::new(Table {
            owners: Mutex::new((0..keys).map(|k| (k, CoreId::new(1))).collect()),
            stale: CoreId::new(n),
            wrong: CoreId::new(0),
            lag: AtomicU32::new(0),
        });
        let cluster = Cluster::start(n, views(&table), plain).await;
        let moving = Arc::new(AtomicBool::new(true));
        let mover = {
            let (table, moving) = (table.clone(), moving.clone());
            rt::spawn(async move {
                let mut step = 0u64;
                while moving.load(Ordering::SeqCst) {
                    let key = step % keys;
                    let to = CoreId::new(1 + ((step / keys + key) % (n as u64 - 1)) as u32);
                    table.owners.lock().unwrap().insert(key, to);
                    step += 1;
                    rt::sleep(Duration::from_micros(300)).await;
                }
            })
        };
        let clients: Vec<_> = (0..n).map(|core| cluster.client(core)).collect();
        let calls = 120u64;
        let codes = futures_util::future::join_all((0..calls).map(|i| {
            let c = &clients[if i % 2 == 0 {
                0
            } else {
                (i % n as u64) as usize
            }];
            async move {
                match where_is(c, Some(i % keys)).await {
                    Ok(_) => Code::Ok,
                    Err(status) => status.code(),
                }
            }
        }))
        .await;
        moving.store(false, Ordering::SeqCst);
        mover.await.unwrap();
        // Every call ran on a core that owned its key when it arrived there,
        // or gave up after a few bounces.
        let ok = codes.iter().filter(|c| **c == Code::Ok).count();
        assert!(
            codes
                .iter()
                .all(|c| matches!(c, Code::Ok | Code::Unavailable)),
            "{codes:?}"
        );
        assert!(ok > calls as usize / 2, "only {ok} of {calls} calls ran");
        assert_eq!(cluster.ended("/test.Shard/Where").len(), ok);
        assert!(
            cluster
                .ended("/test.Shard/Where")
                .iter()
                .all(|(core, _)| *core != 0),
            "a call ran on core 0, which owns no key"
        );
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

#[test]
fn owner_not_serving_fails_with_unavailable() {
    rt::test(|| async {
        let mut cluster = Cluster::hashed(2, plain).await;
        cluster.stop_core(1).await;
        let c = cluster.client(0);
        let key = key_on(&HashPlacement::new(2), 1);
        let err = where_is(&c, Some(key)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // Calls core 0 owns still run.
        let key = key_on(&HashPlacement::new(2), 0);
        assert_from(&where_is(&c, Some(key)).await.unwrap(), 0);
        c.inner().close();
        cluster.stop().await;
    });
}

/// With `serve_per_core` on one shared port, the kernel picks the accepting
/// core; every call still runs on its owner's thread.
#[cfg(not(grpc_compio_sim))]
#[test]
fn serve_per_core_routes_to_the_owner() {
    use grpc_compio::transport::{CoreIndex, serve_per_core};

    let n = 4u32;
    let group = CoreGroup::new(n);
    let server = serve_per_core(n as usize, "127.0.0.1:0".parse().unwrap(), {
        let group = group.clone();
        move |CoreIndex(core)| {
            let core = core as u32;
            Server::builder()
                .core_group(&group, CoreId::new(core))
                .route_by(HashPlacement::new(n), shard_id)
                .add_service(Shard { core })
        }
    })
    .unwrap();
    let addr = server.local_addr();
    let placement = HashPlacement::new(n);
    rt::block_on(async move {
        for conn in 0..16u64 {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let c = Client::new(endpoint.connect_lazy());
            for key in conn * 8..conn * 8 + 8 {
                let text = where_is(&c, Some(key)).await.unwrap();
                let (core, thread) = text.split_once('/').unwrap();
                let owner = placement.core(key).get();
                assert_eq!(core, owner.to_string());
                assert_eq!(thread, format!("grpc-compio-core-{owner}"));
            }
            c.inner().close();
        }
    });
    server.shutdown();
    server.join().unwrap();
    group.close();
}

/// What the layered cluster's hooks saw, on every core.
static HOPS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Attaches a [`HopHook`] to every call.
struct HopLayer;

impl grpc_compio::service::Layer for HopLayer {
    async fn call(&self, mut call: Call, next: grpc_compio::service::Next<'_>) -> Status {
        let method = call.method().to_owned();
        call.hook(HopHook(method));
        next.run(call).await
    }
}

/// Logs the core each response came from and the end of the call.
struct HopHook(String);

impl grpc_compio::service::CallHook for HopHook {
    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        use prost::Message as _;
        let text = Msg::decode(message.clone()).unwrap().text;
        let core = text.split('/').next().unwrap().to_owned();
        HOPS.lock().unwrap().push(format!("{} from {core}", self.0));
        Ok(message)
    }

    fn on_end(&self, status: &mut Status) {
        HOPS.lock()
            .unwrap()
            .push(format!("{} end {:?}", self.0, status.code()));
    }
}

fn layered(server: Server) -> Server {
    server.layer(HopLayer)
}

/// Waits until a call to `method` has ended, then a little longer (so a
/// second end would show), and gives what the hooks logged for it.
async fn hops(method: &str) -> Vec<String> {
    let logged = || -> Vec<String> {
        HOPS.lock()
            .unwrap()
            .iter()
            .filter(|e| e.starts_with(method))
            .cloned()
            .collect()
    };
    rt::timeout(Duration::from_secs(10), async {
        while !logged().iter().any(|e| e.contains(" end ")) {
            rt::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the call did not end");
    rt::sleep(Duration::from_millis(50)).await;
    logged()
}

/// A call handed to another core runs that core's layers, once, and its
/// hooks end once, however the call ends.
#[test]
fn layers_run_once_on_the_core_a_call_is_handed_to() {
    rt::test(|| async {
        HOPS.lock().unwrap().clear();
        let cluster = Cluster::hashed(2, layered).await;
        let key = key_on(&HashPlacement::new(2), 1);
        let c = cluster.client(0);
        c.inner().ready().await.unwrap();

        assert_from(&where_is(&c, Some(key)).await.unwrap(), 1);
        assert_eq!(
            hops("/test.Shard/Where").await,
            ["/test.Shard/Where from 1", "/test.Shard/Where end Ok"]
        );

        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_millis(100));
        let err = c
            .unary(req, "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let ended = hops("/test.Shard/Sleep").await;
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert!(
            ended[0].ends_with("DeadlineExceeded") || ended[0].ends_with("Cancelled"),
            "{ended:?}"
        );

        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        let mut ticks = resp.into_inner();
        ticks.message().await.unwrap().unwrap();
        drop(ticks);
        let ended = hops("/test.Shard/Ticks").await;
        assert_eq!(
            ended.last().unwrap(),
            "/test.Shard/Ticks end Cancelled",
            "{ended:?}"
        );
        assert_eq!(ended.iter().filter(|e| e.contains(" end ")).count(), 1);
        assert!(ended.iter().all(|e| !e.contains(" from 0")), "{ended:?}");

        c.inner().close();
        cluster.stop().await;
    });
}
