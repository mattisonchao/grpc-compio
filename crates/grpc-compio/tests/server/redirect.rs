//! Server-side core routing: each call runs on the core that owns its route
//! key, whichever core accepted it, and its response names that core in
//! `compio-owner-core`.
//!
//! On compio every core is a thread with its own runtime and listener; under
//! compio-sim every core is a core of one simulated process with its own
//! runtime and listener. Each core listens on its own address, so a test
//! picks the accepting core by the address it connects to.

use crate::common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use common::placements::{HashPlacement, Table, TablePlacement, shard_router};
use common::{connect, framed_msg, read_answer, request};
use futures_util::StreamExt;
use grpc_compio::client::{Channel, CoreAwareChannel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Core, CoreId, Lookup, Placement, RouteKey};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Msg {
    /// Who answered: `core/thread`.
    #[prost(string, tag = "1")]
    pub(super) text: String,
    #[prost(int64, tag = "2")]
    pub(super) value: i64,
    #[prost(bytes = "vec", tag = "3")]
    pad: Vec<u8>,
}

pub(super) fn msg(value: i64) -> Msg {
    Msg {
        value,
        ..Msg::default()
    }
}

pub(super) type Codec = ProstCodec<Msg, Msg>;

/// The test service, built on each core; every answer names that core.
struct Shard {
    core: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

/// The answering core and where it ran: its thread on compio, its core of
/// the cluster's process (as `core-K`) on compio-sim, whose cores share one
/// thread.
fn who(core: u32) -> String {
    #[cfg(not(compio_sim))]
    let ran_on = std::thread::current().name().unwrap_or("?").to_owned();
    #[cfg(compio_sim)]
    let ran_on = match compio_sim::process::core_index() {
        Some(index) => format!("core-{index}"),
        None => "?".to_owned(),
    };
    format!("{core}/{ran_on}")
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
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
            // Fails at once: a Trailers-Only response.
            "/test.Shard/Fail" => {
                grpc.unary(call, move |_req: Request<Msg>| async move {
                    Err::<Response<Msg>, _>(Status::not_found(who(core)))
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
            method: call.path().to_owned(),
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

/// How each core of a test cluster routes calls.
#[derive(Clone)]
enum Routing {
    /// No `route_by`: the default router.
    None,
    /// A hash over the cores.
    Hash,
    /// A least-loaded table, resolved on a miss.
    Table(Arc<Table>),
    /// A shared table seen through views that can lag.
    Views(Arc<Stale>),
}

#[cfg(not(compio_sim))]
type Runner = std::thread::JoinHandle<()>;
/// Set once the core's server has stopped.
#[cfg(compio_sim)]
type Runner = std::rc::Rc<std::cell::Cell<bool>>;

/// `n` cores, each serving on its own address with its own placement.
pub(super) struct Cluster {
    n: u32,
    pub(super) addrs: Vec<SocketAddr>,
    /// Each core, as its server was given it.
    cores: Vec<Core>,
    log: Log,
    stops: Vec<Arc<Stop>>,
    runners: Vec<Option<Runner>>,
}

impl Cluster {
    async fn start(n: u32, routing: Routing, configure: fn(Server) -> Server) -> Self {
        let log = Log::default();
        let mut slots = Vec::new();
        let mut stops = Vec::new();
        let mut runners = Vec::new();
        let mut given = Vec::new();
        #[cfg(compio_sim)]
        let mut cores = Vec::new();
        for core in Core::group(n) {
            given.push(core.clone());
            let slot = Arc::new(Mutex::new(None));
            let stop = Arc::new(Stop::default());
            let (log, routing) = (log.clone(), routing.clone());
            let (slot2, stop2) = (slot.clone(), stop.clone());
            let index = core.id().get();
            let make = move || serve_core(core, routing, configure, log, slot2, stop2);
            #[cfg(not(compio_sim))]
            let runner = std::thread::Builder::new()
                .name(format!("core-{index}"))
                .spawn(move || rt::block_on(make()))
                .unwrap();
            #[cfg(compio_sim)]
            let runner = {
                let finished = Runner::default();
                let done = finished.clone();
                let _ = index;
                cores.push(async move {
                    make().await;
                    done.set(true);
                });
                finished
            };
            slots.push(slot);
            stops.push(stop);
            runners.push(Some(runner));
        }
        // On compio-sim, core K of the cluster is core K of one process with
        // `n` cores, on a machine of its own.
        #[cfg(compio_sim)]
        common::on_cores("cluster", cores);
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
            n,
            addrs,
            cores: given,
            log,
            stops,
            runners,
        }
    }

    /// A cluster with the default router: no `route_by`.
    pub(super) async fn start_unrouted(n: u32) -> Self {
        Cluster::start(n, Routing::None, plain).await
    }

    /// A cluster routing by hash.
    pub(super) async fn hashed(n: u32, configure: fn(Server) -> Server) -> Self {
        Cluster::start(n, Routing::Hash, configure).await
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
    pub(super) async fn stop_core(&mut self, core: u32) {
        self.stops[core as usize].fire();
        let runner = self.runners[core as usize].take().unwrap();
        #[cfg(not(compio_sim))]
        {
            // Join off this core, so its runtime keeps going meanwhile.
            while !runner.is_finished() {
                rt::sleep(Duration::from_millis(1)).await;
            }
            runner.join().unwrap();
        }
        #[cfg(compio_sim)]
        while !runner.get() {
            rt::sleep(Duration::from_millis(1)).await;
        }
    }

    pub(super) async fn stop(mut self) {
        for core in 0..self.n {
            if self.runners[core as usize].is_some() {
                self.stop_core(core).await;
            }
        }
    }
}

async fn serve_core(
    core: Core,
    routing: Routing,
    configure: fn(Server) -> Server,
    log: Log,
    slot: Arc<Mutex<Option<SocketAddr>>>,
    stop: Arc<Stop>,
) {
    // Loopback on compio; on compio-sim, any port of the cluster's machine,
    // which the test reaches at the machine's address.
    #[cfg(not(compio_sim))]
    let (bind, ip) = ("127.0.0.1:0", None);
    #[cfg(compio_sim)]
    let (bind, ip) = (
        "0.0.0.0:0",
        compio_sim::process::current().map(|p| p.machine().ip()),
    );
    let listener = Listener::bind(bind.parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let mut addr = listener.local_addr().unwrap();
    if let Some(ip) = ip {
        addr.set_ip(ip);
    }
    *slot.lock().unwrap() = Some(addr);
    let me = core.id();
    let server = configure(Server::builder())
        .observer(Recorder {
            core: me.get(),
            log,
        })
        .core(&core);
    let mut server = match routing {
        Routing::None => server,
        Routing::Hash => server.route_by(HashPlacement::new(core.count()), shard_router),
        Routing::Table(table) => server.route_by(TablePlacement::new(&table, me), shard_router),
        Routing::Views(stale) => server.route_by(View { stale, me }, shard_router),
    };
    server
        .add_service(Shard { core: me.get() })
        .serve_with_listener(listener, stop.wait())
        .await
        .unwrap();
}

pub(super) fn plain(server: Server) -> Server {
    server
}

pub(super) fn keyed<T>(message: T, key: u64) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

/// Checks a `core/thread` answer came from `core`, on its own thread (on
/// compio) or its own core of the process (on compio-sim).
pub(super) fn assert_from(text: &str, core: u32) {
    let (answered, ran_on) = text.split_once('/').unwrap();
    assert_eq!(answered, core.to_string(), "answered by {text}");
    assert_eq!(ran_on, format!("core-{core}"), "answered by {text}");
}

/// The owner core a response names, if any.
pub(super) fn hint(metadata: &MetadataMap) -> Option<u32> {
    let value = metadata.get("compio-owner-core")?;
    Some(value.to_str().unwrap().parse().unwrap())
}

/// Calls `Where` with `key` (if any): the answering core's `core/thread`,
/// and the owner core the response names.
async fn where_is(c: &Client<Channel>, key: Option<u64>) -> Result<(String, Option<u32>), Status> {
    let req = match key {
        Some(key) => keyed(msg(0), key),
        None => Request::new(msg(0)),
    };
    let reply = c.unary(req, "/test.Shard/Where", Codec::default()).await?;
    let hinted = hint(reply.metadata());
    Ok((reply.into_inner().text, hinted))
}

#[test]
fn the_default_router_keeps_calls_where_they_arrive() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::start(n, Routing::None, plain).await;
        for core in 0..n {
            let c = cluster.client(core);
            for key in [None, Some(0), Some(1), Some(2)] {
                let (text, hinted) = where_is(&c, key).await.unwrap();
                assert_from(&text, core);
                assert_eq!(hinted, None, "no hint without route_by");
            }
            c.inner().close();
        }
        let ended = cluster.settled("/test.Shard/Where", 4 * n as usize).await;
        for core in 0..n {
            assert_eq!(ended.iter().filter(|(c, _)| *c == core).count(), 4);
        }
        cluster.stop().await;
    });
}

#[test]
fn a_rejected_call_is_answered_where_it_arrives_and_never_runs() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let h2 = connect(cluster.addrs[1]).await;
        let mut send = h2.clone();
        let answer = common::call(
            &mut send,
            request("/test.Shard/Where", &[("shard-id", "not-a-number")]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(answer.code(), Code::InvalidArgument);
        assert_eq!(answer.status().message(), "bad shard-id");
        // Trailers-Only, with no owner named.
        assert!(answer.trailers.is_none());
        assert!(answer.headers.get("compio-owner-core").is_none());
        // A good call still runs, so its end is the only one observed.
        let key = HashPlacement::new(2).key_on(1).to_string();
        let answer = common::call(
            &mut send,
            request("/test.Shard/Where", &[("shard-id", &key)]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(1, Code::Ok)]
        );
        rt::sleep(Duration::from_millis(20)).await;
        assert_eq!(cluster.ended("/test.Shard/Where").len(), 1);
        drop(h2);
        cluster.stop().await;
    });
}

#[test]
fn owned_call_runs_where_it_arrives_and_names_its_core() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for core in 0..n {
            let c = cluster.client(core);
            let (text, hinted) = where_is(&c, Some(placement.key_on(core))).await.unwrap();
            assert_from(&text, core);
            // Ran where it arrived, and still names its owner, so a client
            // learns it.
            assert_eq!(hinted, Some(core));
            // No key: runs where it arrived, and names no owner.
            let (text, hinted) = where_is(&c, None).await.unwrap();
            assert_from(&text, core);
            assert_eq!(hinted, None);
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
fn call_on_the_wrong_core_hops_to_its_owner() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let c = cluster.client(accepting);
            for owner in 0..n {
                let (text, hinted) = where_is(&c, Some(placement.key_on(owner))).await.unwrap();
                assert_from(&text, owner);
                assert_eq!(hinted, Some(owner));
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

/// The hint goes in the first header block only: the response headers, or
/// the Trailers-Only block of a call that fails at once. Never in trailers.
#[test]
fn the_hint_is_in_the_first_header_block_only() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1).to_string();
        let h2 = connect(cluster.addrs[0]).await;
        let mut send = h2.clone();
        let ok = common::call(
            &mut send,
            request("/test.Shard/Where", &[("shard-id", &key)]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(ok.code(), Code::Ok);
        assert_eq!(ok.headers.get("compio-owner-core").unwrap(), "1");
        let trailers = ok.trailers.as_ref().expect("trailers after the headers");
        assert!(trailers.get("compio-owner-core").is_none());

        let failed = common::call(
            &mut send,
            request("/test.Shard/Fail", &[("shard-id", &key)]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(failed.code(), Code::NotFound);
        assert!(failed.trailers.is_none(), "a Trailers-Only response");
        assert_eq!(failed.headers.get("compio-owner-core").unwrap(), "1");
        assert!(failed.status().message().starts_with("1/"));
        drop(h2);

        // The client sees it in the failed call's metadata too.
        let c = cluster.client(0);
        let err = c
            .unary(keyed(msg(0), 1), "/test.Shard/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let owner = HashPlacement::new(2).owner(1).get();
        assert_eq!(hint(err.metadata()), Some(owner));
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn deadline_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1);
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
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);
        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        // A stream names its owner with its first headers.
        assert_eq!(hint(resp.metadata()), Some(1));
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
        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn streaming_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);

        let input = futures_util::stream::iter((1..=20).map(msg));
        let reply = c
            .client_streaming(keyed(input, key), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint(reply.metadata()), Some(1));
        let reply = reply.into_inner();
        assert_eq!(reply.value, 210);
        assert_from(&reply.text, 1);

        let input = futures_util::stream::iter((0..50).map(msg));
        let echoes = c
            .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint(echoes.metadata()), Some(1));
        let mut echoes = echoes.into_inner();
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
        let key = HashPlacement::new(2).key_on(1).to_string();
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
            let owner = placement.owner(key).get();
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

/// A table placement misses on a key a core hasn't seen, resolves it
/// (asynchronously) once on that core, and finds it with `lookup` after.
#[test]
fn a_missed_key_is_resolved_once_per_core() {
    rt::test(|| async {
        let n = 3;
        let table = Table::new(n);
        let cluster = Cluster::start(n, Routing::Table(table.clone()), plain).await;
        let clients: Vec<_> = (0..n).map(|core| cluster.client(core)).collect();
        // Many calls for a few keys at once: every core accepts calls for
        // every key.
        let keys = 6u64;
        let calls = futures_util::future::join_all((0..keys * u64::from(n) * 3).map(|i| {
            let c = &clients[((i / keys) % u64::from(n)) as usize];
            async move { (i % keys, where_is(c, Some(i % keys)).await.unwrap()) }
        }))
        .await;
        // Least loaded: 6 keys on 3 cores, 2 each.
        let mut owners = HashMap::new();
        for key in 0..keys {
            owners.insert(key, table.place(RouteKey::from(key)).get());
        }
        for core in 0..n {
            assert_eq!(owners.values().filter(|c| **c == core).count(), 2);
        }
        for (key, (text, hinted)) in calls {
            assert_from(&text, owners[&key]);
            assert_eq!(hinted, Some(owners[&key]));
        }
        // Each core resolved each key once, however many calls for it it
        // accepted at once, and whether it missed as the accepting core or
        // as the owner a call was handed to.
        for core in 0..n {
            for key in 0..keys {
                let resolves = table.resolves(core, key);
                assert_eq!(
                    resolves, 1,
                    "core {core} resolved key {key} {resolves} times"
                );
            }
        }
        // Known everywhere now: more calls resolve nothing.
        let before = table.total_resolves();
        for c in &clients {
            for key in 0..keys {
                assert_from(&where_is(c, Some(key)).await.unwrap().0, owners[&key]);
            }
        }
        assert_eq!(table.total_resolves(), before);
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

/// A shared table of owners seen through per-core views. Core `stale`'s
/// view answers `lag` lookups with `wrong` before it catches up with the
/// table; a key the table doesn't have runs where it is.
struct Stale {
    owners: Mutex<HashMap<RouteKey, CoreId>>,
    stale: CoreId,
    wrong: CoreId,
    lag: AtomicU32,
}

#[derive(Clone)]
struct View {
    stale: Arc<Stale>,
    me: CoreId,
}

impl Placement for View {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let stale = &self.stale;
        // The table's lock also orders the lag countdown.
        let owners = stale.owners.lock().unwrap();
        if self.me == stale.stale {
            let lag = stale.lag.load(Ordering::SeqCst);
            if lag > 0 {
                stale.lag.store(lag - 1, Ordering::SeqCst);
                return Lookup::Core(stale.wrong);
            }
        }
        match owners.get(&key) {
            Some(owner) => Lookup::Core(*owner),
            None => Lookup::Here,
        }
    }
}

#[test]
fn stale_owner_bounces_the_call_back() {
    rt::test(|| async {
        // Core 0 still thinks core 1 owns key 7, which moved to core 2.
        let stale = Arc::new(Stale {
            owners: Mutex::new(HashMap::from([(RouteKey::from(7), CoreId::new(2))])),
            stale: CoreId::new(0),
            wrong: CoreId::new(1),
            lag: AtomicU32::new(1),
        });
        let cluster = Cluster::start(3, Routing::Views(stale.clone()), plain).await;
        let c = cluster.client(0);
        let (text, hinted) = where_is(&c, Some(7)).await.unwrap();
        assert_from(&text, 2);
        assert_eq!(hinted, Some(2), "names the core that really owns it");
        assert_eq!(stale.lag.load(Ordering::SeqCst), 0);
        // Core 1 gave it back without running it.
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(2, Code::Ok)]
        );

        // Stale for longer than the hand-offs allow: the call fails, unrun.
        stale.lag.store(100, Ordering::SeqCst);
        let err = where_is(&c, Some(7)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(hint(err.metadata()).is_none());
        // The first hand-off and four more lookups on core 0 after bounces.
        assert_eq!(stale.lag.load(Ordering::SeqCst), 100 - 5);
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
        let stale = Arc::new(Stale {
            owners: Mutex::new(
                (0..keys)
                    .map(|k| (RouteKey::from(k), CoreId::new(1)))
                    .collect(),
            ),
            stale: CoreId::new(n),
            wrong: CoreId::new(0),
            lag: AtomicU32::new(0),
        });
        let cluster = Cluster::start(n, Routing::Views(stale.clone()), plain).await;
        let moving = Arc::new(AtomicBool::new(true));
        let mover = {
            let (stale, moving) = (stale.clone(), moving.clone());
            rt::spawn(async move {
                let mut step = 0u64;
                while moving.load(Ordering::SeqCst) {
                    let key = step % keys;
                    let to = CoreId::new(1 + ((step / keys + key) % (n as u64 - 1)) as u32);
                    stale.owners.lock().unwrap().insert(RouteKey::from(key), to);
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
        let placement = HashPlacement::new(2);
        let err = where_is(&c, Some(placement.key_on(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // Calls core 0 owns still run.
        let key = placement.key_on(0);
        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 0);
        c.inner().close();
        cluster.stop().await;
    });
}

/// A second server given a core that already has one fails with
/// `Error::Config`, and the core's own server keeps taking its hand-offs:
/// the second never replaced it as the core's receiver.
#[test]
fn a_second_server_on_a_served_core_fails_and_the_first_keeps_its_hops() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let second = Server::builder()
            .core(&cluster.cores[1])
            .route_by(placement, shard_router)
            .add_service(Shard { core: 1 })
            .serve("127.0.0.1:0".parse().unwrap())
            .await;
        match second {
            Err(grpc_compio::transport::Error::Config(message)) => {
                assert!(message.contains("core 1"), "{message}")
            }
            other => panic!("expected Error::Config, got {other:?}"),
        }
        // Calls core 1 owns, accepted on core 0, still hop to the first
        // server, on core 1's own thread or core.
        let c = cluster.client(0);
        for _ in 0..3 {
            let (text, hinted) = where_is(&c, Some(placement.key_on(1))).await.unwrap();
            assert_from(&text, 1);
            assert_eq!(hinted, Some(1));
        }
        c.inner().close();
        cluster.stop().await;
    });
}

/// A `CoreAwareChannel` running the server's router learns each key's owner
/// from the hints, whichever core its connection reached.
#[test]
fn a_core_aware_channel_learns_the_owner_cores() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let endpoint = Endpoint::from_shared(format!("http://{}", cluster.addrs[0])).unwrap();
        let channel = CoreAwareChannel::new(endpoint).route_by(shard_router);
        let c = Client::new(channel.clone());
        for key in 0..12u64 {
            assert_eq!(channel.cached_core(RouteKey::from(key)), None);
            let reply = c
                .unary(keyed(msg(0), key), "/test.Shard/Where", Codec::default())
                .await
                .unwrap();
            assert_from(&reply.into_inner().text, placement.owner(key).get());
            assert_eq!(
                channel.cached_core(RouteKey::from(key)),
                Some(placement.owner(key))
            );
        }
        drop(c);
        channel.shutdown();
        cluster.stop().await;
    });
}

/// With every core on one shared port, the kernel (or compio-sim's
/// `SO_REUSEPORT` steering) picks the accepting core; every call still runs
/// on its owner. On compio through `serve_per_core` and its threads; on
/// compio-sim through `PerCoreServer::start` on the cores of one process,
/// as compio-sim runs no threads.
#[test]
fn serve_per_core_routes_to_the_owner() {
    const N: u32 = 4;

    fn per_core(core: Core) -> grpc_compio::server::Router {
        Server::builder()
            .core(&core)
            .route_by(HashPlacement::new(core.count()), shard_router)
            .add_service(Shard {
                core: core.id().get(),
            })
    }

    /// Calls over many connections, each answered by its key's owner.
    async fn calls_run_on_their_owner(addr: SocketAddr) {
        let placement = HashPlacement::new(N);
        for conn in 0..16u64 {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let c = Client::new(endpoint.connect_lazy());
            for key in conn * 8..conn * 8 + 8 {
                let (text, hinted) = where_is(&c, Some(key)).await.unwrap();
                let (core, ran_on) = text.split_once('/').unwrap();
                let owner = placement.owner(key).get();
                assert_eq!(core, owner.to_string());
                let expected = if cfg!(compio_sim) {
                    format!("core-{owner}")
                } else {
                    format!("grpc-compio-core-{owner}")
                };
                assert_eq!(ran_on, expected);
                assert_eq!(hinted, Some(owner));
            }
            c.inner().close();
        }
    }

    #[cfg(not(compio_sim))]
    {
        let server = grpc_compio::server::serve_per_core(
            N as usize,
            "127.0.0.1:0".parse().unwrap(),
            per_core,
        )
        .unwrap();
        let addr = server.local_addr().unwrap();
        rt::block_on(calls_run_on_their_owner(addr));
        server.shutdown();
        server.join().unwrap();
    }
    #[cfg(compio_sim)]
    rt::test(|| {
        let process = compio_sim::process::Builder::new("server").cores(N as usize);
        common::on_process(process, async {
            let server = grpc_compio::server::PerCoreServer::start(
                N as usize,
                "127.0.0.1:0".parse().unwrap(),
                per_core,
            )
            .await
            .unwrap();
            calls_run_on_their_owner(server.local_addr().unwrap()).await;
            server.shutdown();
            server.wait().await.unwrap();
        })
        .join()
    });
}

/// What the layered cluster's hooks saw, on every core.
static HOPS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Attaches a [`HopHook`] to every call.
struct HopLayer;

impl grpc_compio::service::Layer for HopLayer {
    async fn call(&self, mut call: Call, next: grpc_compio::service::Next<'_>) -> Status {
        let method = call.path().to_owned();
        HOPS.lock().unwrap().push(format!("{method} start"));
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

/// What the hooks logged for calls to `method`.
fn logged(method: &str) -> Vec<String> {
    HOPS.lock()
        .unwrap()
        .iter()
        .filter(|e| e.starts_with(method))
        .cloned()
        .collect()
}

/// Waits until the log for `method` has an entry containing `what`, and
/// gives the log for it. The 10 s bound only stops a hang; nothing depends
/// on how long a step takes (#153).
async fn hops_until(method: &str, what: &str) -> Vec<String> {
    rt::timeout(Duration::from_secs(10), async {
        loop {
            let log = logged(method);
            if log.iter().any(|e| e.contains(what)) {
                return log;
            }
            rt::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {what:?} for {method}: {:?}", logged(method)))
}

/// A call handed to another core runs that core's layers, once, and its
/// hooks end once, however the call ends.
///
/// It waits on what the hooks log, not on time: a call is ended only once
/// core 1's layer has seen it. (A client deadline that could fire while the
/// call was still being handed over failed it under a slow coverage build:
/// the call then ended before core 1's layer ran, so no hook ever ended,
/// #153.) Whether a hook ended twice is checked once the cluster has
/// stopped and every call is over, rather than after a pause.
#[test]
fn layers_run_once_on_the_core_a_call_is_handed_to() {
    rt::test(|| async {
        HOPS.lock().unwrap().clear();
        let cluster = Cluster::hashed(2, layered).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);
        c.inner().ready().await.unwrap();

        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 1);
        assert_eq!(
            hops_until("/test.Shard/Where", " end ").await,
            [
                "/test.Shard/Where start",
                "/test.Shard/Where from 1",
                "/test.Shard/Where end Ok"
            ]
        );

        // A call that never answers, ended by the client once core 1's
        // layer has it: its hook ends once.
        let sleeping = rt::spawn({
            let c = c.clone();
            async move {
                c.unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default())
                    .await
            }
        });
        hops_until("/test.Shard/Sleep", " start").await;
        drop(sleeping);
        let ended = hops_until("/test.Shard/Sleep", " end ").await;
        assert_eq!(
            ended,
            ["/test.Shard/Sleep start", "/test.Shard/Sleep end Cancelled"]
        );

        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        let mut ticks = resp.into_inner();
        ticks.message().await.unwrap().unwrap();
        drop(ticks);
        let ended = hops_until("/test.Shard/Ticks", " end ").await;
        assert_eq!(
            ended.last().unwrap(),
            "/test.Shard/Ticks end Cancelled",
            "{ended:?}"
        );
        assert!(ended.iter().all(|e| !e.contains(" from 0")), "{ended:?}");

        c.inner().close();
        cluster.stop().await;
        // Every call is over: each ran core 1's layer once, and its hooks
        // ended once.
        for method in [
            "/test.Shard/Where",
            "/test.Shard/Sleep",
            "/test.Shard/Ticks",
        ] {
            let log = logged(method);
            let count = |what: &str| log.iter().filter(|e| e.contains(what)).count();
            assert_eq!((count(" start"), count(" end ")), (1, 1), "{log:?}");
        }
    });
}
