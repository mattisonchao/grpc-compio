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
use std::time::Duration;

use bytes::Bytes;
use common::placements::{HashPlacement, Table, TablePlacement, shard_router};
use common::{connect, framed_msg, read_answer, request};
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Lookup, Placement, RouteKey, SlotId};
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, Listener, ListenerOptions, NamedService, Router, Server, Service, SlotContext,
    Slots, SlotsHandle,
};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};

mod by_message;
mod hops;
mod load;

mod placement;
mod remote;
mod route_request;
mod shared_port;
mod shielded;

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
pub(super) struct Shard {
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
    /// Whatever the test sets on each slot's server.
    Custom(Custom),
}

/// Sets a slot's routing and services on its server.
type Custom = Arc<dyn Fn(&SlotContext, Server) -> Router + Send + Sync>;

/// `n` slots, each serving on its own address with its own placement.
pub(super) struct Cluster {
    pub(super) addrs: Vec<SocketAddr>,
    log: Log,
    slots: SlotsHandle,
    /// Ends the server of the slot a test stops alone.
    stop: Arc<AtomicBool>,
}

impl Cluster {
    async fn start(n: u32, routing: Routing, configure: fn(Server) -> Server) -> Self {
        Cluster::start_with(n, routing, configure, None).await
    }

    /// As [`start`](Self::start); slot `alone`'s server ends when
    /// [`stop_alone`](Self::stop_alone) says so.
    async fn start_with(
        n: u32,
        routing: Routing,
        configure: fn(Server) -> Server,
        alone: Option<u32>,
    ) -> Self {
        let log = Log::default();
        let stop = Arc::new(AtomicBool::new(false));
        let (sender, bound) = std::sync::mpsc::channel();
        let (seen, stopping) = (log.clone(), stop.clone());
        let slots = Slots::new("slot", n as usize)
            .add_server(move |slot| {
                let (sender, stopping) = (sender.clone(), stopping.clone());
                let router = router(&slot, &routing, configure, seen.clone());
                async move {
                    let me = slot.id().get();
                    let any = "127.0.0.1:0".parse().unwrap();
                    let listener = if alone == Some(me) {
                        let listener = rt::TcpListener::bind(any).await?;
                        sender.send((me, listener.local_addr()?))?;
                        Listener::from_incoming(accepted_until(listener, stopping))
                    } else {
                        let listener = Listener::bind(any, ListenerOptions::new()).await?;
                        sender.send((me, listener.local_addr()?))?;
                        listener
                    };
                    Ok(router.listener(listener))
                }
            })
            .serve();
        slots.ready().await.unwrap();
        let mut addrs: Vec<(u32, SocketAddr)> = bound.try_iter().collect();
        addrs.sort_unstable();
        Cluster {
            addrs: addrs.into_iter().map(|(_, addr)| addr).collect(),
            log,
            slots,
            stop,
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

    /// A cluster routing by hash, slot `alone`'s server to be stopped with
    /// [`stop_alone`](Self::stop_alone).
    pub(super) async fn hashed_with(n: u32, alone: u32) -> Self {
        Cluster::start_with(n, Routing::Hash, plain, Some(alone)).await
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

    /// Ends the server of the slot named at the start, which has no
    /// connection open; the slot runs on without one.
    pub(super) async fn stop_alone(&self, slot: u32) {
        self.stop.store(true, Ordering::Release);
        let closed = async {
            while rt::TcpStream::connect(self.addrs[slot as usize])
                .await
                .is_ok()
            {
                rt::sleep(Duration::from_millis(1)).await;
            }
        };
        rt::timeout(Duration::from_secs(10), closed)
            .await
            .expect("the slot's server stops");
        // The listener is closed; the server is gone a moment later.
        rt::sleep(Duration::from_millis(20)).await;
    }

    /// Starts the slots' graceful shutdown; [`stop`](Self::stop) waits
    /// for it.
    pub(super) fn shut_down(&self) {
        self.slots.shutdown();
    }

    pub(super) async fn stop(self) {
        common::stop_slots(self.slots).await;
    }
}

/// The connections `listener` accepts, until `stop` is set.
fn accepted_until(
    listener: rt::TcpListener,
    stop: Arc<AtomicBool>,
) -> impl futures_util::Stream<Item = std::io::Result<rt::TcpStream>> {
    futures_util::stream::unfold(listener, move |listener| {
        let stop = stop.clone();
        async move {
            while !stop.load(Ordering::Acquire) {
                let accept = rt::timeout(Duration::from_millis(5), listener.accept()).await;
                if let Ok(accepted) = accept {
                    return Some((accepted.map(|(stream, _)| stream), listener));
                }
            }
            None
        }
    })
}

/// Slot `slot`'s server.
fn router(
    slot: &SlotContext,
    routing: &Routing,
    configure: fn(Server) -> Server,
    log: Log,
) -> Router {
    let me = slot.id();
    let server = configure(Server::builder()).observer(Recorder {
        slot: me.get(),
        log,
    });
    let mut server = match routing.clone() {
        Routing::None => server,
        Routing::Hash => server.route_by(HashPlacement::new(slot.count()), shard_router),
        Routing::Table(table) => server.route_by(TablePlacement::new(&table, me), shard_router),
        Routing::Views(stale) => server.route_by(View { stale, me }, shard_router),
        Routing::Custom(custom) => return custom(slot, server),
    };
    server.add_service(Shard { slot: me.get() })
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
