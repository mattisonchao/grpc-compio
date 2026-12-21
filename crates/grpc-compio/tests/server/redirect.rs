//! Server-side core routing: each call runs on the core that owns its route
//! key, whichever core accepted it, and its response names that core in
//! `compio-owner-core`.
//!
//! Every core is a thread with its own runtime and listener. Each core listens
//! on its own address, so a test picks the accepting core by the address it
//! connects to.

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

mod hops;
mod load;
mod per_core;
mod placement;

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

/// The answering core and the thread it ran on.
fn who(core: u32) -> String {
    let ran_on = std::thread::current().name().unwrap_or("?").to_owned();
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

type Runner = std::thread::JoinHandle<()>;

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
        for core in Core::group(n) {
            given.push(core.clone());
            let slot = Arc::new(Mutex::new(None));
            let stop = Arc::new(Stop::default());
            let (log, routing) = (log.clone(), routing.clone());
            let (slot2, stop2) = (slot.clone(), stop.clone());
            let index = core.id().get();
            let make = move || serve_core(core, routing, configure, log, slot2, stop2);
            let runner = std::thread::Builder::new()
                .name(format!("core-{index}"))
                .spawn(move || rt::block_on(make()))
                .unwrap();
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
        {
            // Join off this core, so its runtime keeps going meanwhile.
            while !runner.is_finished() {
                rt::sleep(Duration::from_millis(1)).await;
            }
            runner.join().unwrap();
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
    let (bind, ip) = ("127.0.0.1:0", None);
    let listener = Listener::bind(bind.parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let mut addr = listener.local_addr().unwrap();
    if let Some(ip) = ip {
        addr.set_ip(ip);
    }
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
    let serving = server
        .add_service(Shard { core: me.get() })
        .serve_with_listener(listener, stop.wait());
    let mut serving = std::pin::pin!(serving);
    // The first poll claims the core for this server. Only then is the
    // address published, so a test that starts another server on the core
    // finds it served: published at bind, the other server could claim the
    // core first, and this one fail (#196).
    let first = std::future::poll_fn(|cx| Poll::Ready(serving.as_mut().poll(cx))).await;
    *slot.lock().unwrap() = Some(addr);
    match first {
        Poll::Ready(served) => served.unwrap(),
        Poll::Pending => serving.await.unwrap(),
    }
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

/// Checks a `core/thread` answer came from `core`, on its own thread.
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
