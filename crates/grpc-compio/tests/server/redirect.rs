//! Server-side slot routing: each call runs on the slot that owns its route
//! key, whichever slot accepted it, and its response names that slot in
//! `compio-owner-slot`.
//!
//! Every slot is a thread with its own runtime and listener. Each slot listens
//! on its own address, so a test picks the accepting slot by the address it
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
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Lookup, Placement, RouteKey, Slot, SlotId};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};

mod hops;
mod load;
mod per_slot;
mod placement;
mod route_request;

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Msg {
    /// Who answered: `slot/thread`.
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

/// The test service, built on each slot; every answer names that slot.
struct Shard {
    slot: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

/// The answering slot and the thread it ran on.
fn who(slot: u32) -> String {
    let ran_on = std::thread::current().name().unwrap_or("?").to_owned();
    format!("{slot}/{ran_on}")
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Shard/Where" => {
                grpc.unary(call, move |req| async move {
                    Ok(Response::new(Msg {
                        text: who(slot),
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
                                text: who(slot),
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
                            text: who(slot),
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
                        text: who(slot),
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
                        text: format!("{slot}/{buffered}"),
                        value: read,
                        pad: Vec::new(),
                    }))
                })
                .await
            }
            // Fails at once: a Trailers-Only response.
            "/test.Shard/Fail" => {
                grpc.unary(call, move |_req: Request<Msg>| async move {
                    Err::<Response<Msg>, _>(Status::not_found(who(slot)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Every call any slot's observer saw end: the slot, the method and the
/// code.
type Log = Arc<Mutex<Vec<(u32, String, Code)>>>;

struct Recorder {
    slot: u32,
    log: Log,
}

struct Span {
    slot: u32,
    method: String,
    log: Log,
}

impl CallObserver for Recorder {
    type Span = Span;
    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        Span {
            slot: self.slot,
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
            .push((self.slot, self.method, status.code()));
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

/// How each slot of a test cluster routes calls.
#[derive(Clone)]
enum Routing {
    /// No `route_by`: the default router.
    None,
    /// A hash over the slots.
    Hash,
    /// A least-loaded table, resolved on a miss.
    Table(Arc<Table>),
    /// A shared table seen through views that can lag.
    Views(Arc<Stale>),
}

type Runner = std::thread::JoinHandle<()>;

/// `n` slots, each serving on its own address with its own placement.
pub(super) struct Cluster {
    n: u32,
    pub(super) addrs: Vec<SocketAddr>,
    /// Each slot, as its server was given it.
    slots: Vec<Slot>,
    log: Log,
    stops: Vec<Arc<Stop>>,
    runners: Vec<Option<Runner>>,
}

impl Cluster {
    async fn start(n: u32, routing: Routing, configure: fn(Server) -> Server) -> Self {
        let log = Log::default();
        let mut addr_cells = Vec::new();
        let mut stops = Vec::new();
        let mut runners = Vec::new();
        let mut given = Vec::new();
        for slot in Slot::group(n) {
            given.push(slot.clone());
            let addr_cell = Arc::new(Mutex::new(None));
            let stop = Arc::new(Stop::default());
            let (log, routing) = (log.clone(), routing.clone());
            let (cell2, stop2) = (addr_cell.clone(), stop.clone());
            let index = slot.id().get();
            let make = move || serve_slot(slot, routing, configure, log, cell2, stop2);
            let runner = std::thread::Builder::new()
                .name(format!("slot-{index}"))
                .spawn(move || rt::block_on(make()))
                .unwrap();
            addr_cells.push(addr_cell);
            stops.push(stop);
            runners.push(Some(runner));
        }
        let mut addrs = Vec::new();
        for addr_cell in addr_cells {
            loop {
                if let Some(addr) = *addr_cell.lock().unwrap() {
                    addrs.push(addr);
                    break;
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        }
        Cluster {
            n,
            addrs,
            slots: given,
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

    fn client(&self, slot: u32) -> Client<Channel> {
        let endpoint =
            Endpoint::from_shared(format!("http://{}", self.addrs[slot as usize])).unwrap();
        Client::new(endpoint.connect_lazy())
    }

    /// The calls to `method` the observers saw end.
    fn ended(&self, method: &str) -> Vec<(u32, Code)> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, m, _)| m == method)
            .map(|&(slot, _, code)| (slot, code))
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

    /// Stops slot `slot`'s server and waits for it.
    pub(super) async fn stop_slot(&mut self, slot: u32) {
        self.stops[slot as usize].fire();
        let runner = self.runners[slot as usize].take().unwrap();
        {
            // Join off this slot, so its runtime keeps going meanwhile.
            while !runner.is_finished() {
                rt::sleep(Duration::from_millis(1)).await;
            }
            runner.join().unwrap();
        }
    }

    pub(super) async fn stop(mut self) {
        for slot in 0..self.n {
            if self.runners[slot as usize].is_some() {
                self.stop_slot(slot).await;
            }
        }
    }
}

async fn serve_slot(
    slot: Slot,
    routing: Routing,
    configure: fn(Server) -> Server,
    log: Log,
    addr_cell: Arc<Mutex<Option<SocketAddr>>>,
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
    let me = slot.id();
    let server = configure(Server::builder())
        .observer(Recorder {
            slot: me.get(),
            log,
        })
        .slot(&slot);
    let mut server = match routing {
        Routing::None => server,
        Routing::Hash => server.route_by(HashPlacement::new(slot.count()), shard_router),
        Routing::Table(table) => server.route_by(TablePlacement::new(&table, me), shard_router),
        Routing::Views(stale) => server.route_by(View { stale, me }, shard_router),
    };
    let serving = server
        .add_service(Shard { slot: me.get() })
        .listener(listener)
        .serve_with_shutdown(stop.wait());
    let mut serving = std::pin::pin!(serving);
    // The first poll claims the slot for this server. Only then is the
    // address published, so a test that starts another server on the slot
    // finds it served: published at bind, the other server could claim the
    // slot first, and this one fail (#196).
    let first = std::future::poll_fn(|cx| Poll::Ready(serving.as_mut().poll(cx))).await;
    *addr_cell.lock().unwrap() = Some(addr);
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

/// Checks a `slot/thread` answer came from `slot`, on its own thread.
pub(super) fn assert_from(text: &str, slot: u32) {
    let (answered, ran_on) = text.split_once('/').unwrap();
    assert_eq!(answered, slot.to_string(), "answered by {text}");
    assert_eq!(ran_on, format!("slot-{slot}"), "answered by {text}");
}

/// The owner slot a response names, if any.
pub(super) fn hint(metadata: &MetadataMap) -> Option<u32> {
    let value = metadata.get("compio-owner-slot")?;
    Some(value.to_str().unwrap().parse().unwrap())
}

/// Calls `Where` with `key` (if any): the answering slot's `slot/thread`,
/// and the owner slot the response names.
async fn where_is(c: &Client<Channel>, key: Option<u64>) -> Result<(String, Option<u32>), Status> {
    let req = match key {
        Some(key) => keyed(msg(0), key),
        None => Request::new(msg(0)),
    };
    let reply = c.unary(req, "/test.Shard/Where", Codec::default()).await?;
    let hinted = hint(reply.metadata());
    Ok((reply.into_inner().text, hinted))
}

/// A shared table of owners seen through per-slot views. Slot `stale`'s
/// view answers `lag` lookups with `wrong` before it catches up with the
/// table; a key the table doesn't have runs where it is.
struct Stale {
    owners: Mutex<HashMap<RouteKey, SlotId>>,
    stale: SlotId,
    wrong: SlotId,
    lag: AtomicU32,
}

#[derive(Clone)]
struct View {
    stale: Arc<Stale>,
    me: SlotId,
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
                return Lookup::Slot(stale.wrong);
            }
        }
        match owners.get(&key) {
            Some(owner) => Lookup::Slot(*owner),
            None => Lookup::Here,
        }
    }
}
