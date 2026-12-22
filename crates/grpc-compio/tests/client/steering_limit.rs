//! The connection limit on a `SlotAwareChannel`'s steered connections:
//! `Endpoint::max_connections_per_address` (gRFC A105) applies per
//! (address, server slot). Each server slot is its own target: the channel
//! keeps up to that many connections steered to slot K, each one opening
//! with `CONNECT slot-K`, and opens the next only when every connection to K
//! is at the server's stream limit. The ordinary connection keeps the
//! per-address limit on its own.
//!
//! There is no `connections_per_slot` setting any more: it was removed in
//! favour of the endpoint's limit, so `SlotAwareChannel::connections_per_slot`
//! doesn't compile. The tests below set the limit on the endpoint only.
//!
//! The server is a small steering front written in this file: it reads a
//! connection's first bytes, answers `CONNECT slot-K` with `200`, and pipes
//! the connection to the backend that plays slot K; a connection without
//! `CONNECT` goes to slot 0 (the ordinary connection). Backends allow two
//! streams per connection, own the key equal to their slot, and name the
//! owner in `compio-owner-slot` for other keys. Calls are held open
//! (bidirectional streams answering their first message at once), so the
//! tests know exactly how many streams each connection carries.
//!
//!

use crate::common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::Trigger;
use futures_core::Stream;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Streams each backend connection takes at once.
const STREAMS: u32 = 2;

/// How long a test waits to be sure something did not happen.
const SETTLE: Duration = Duration::from_millis(300);

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The reply: the answering slot and the port the call came from at its
    /// backend, which together name its connection (one ephemeral port can
    /// carry connections to two backends at once).
    #[prost(int64, tag = "1")]
    conn: i64,
    /// The reply: the slot that answered.
    #[prost(uint32, tag = "2")]
    slot: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// One backend: plays server slot `slot`, and owns key `slot`.
struct Backend {
    slot: u32,
}

impl NamedService for Backend {
    const NAME: &'static str = "test.Limit";
}

fn shard(metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

impl Service for Backend {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        Grpc::new(Codec::default())
            .streaming(call, move |req: Request<Streaming<Msg>>| async move {
                let owner = shard(req.metadata());
                let port = i64::from(req.remote_addr().map_or(0, |addr| addr.port()));
                let conn = (i64::from(slot) << 16) | port;
                let requests = req.into_inner();
                let replies =
                    futures_util::StreamExt::map(requests, move |m| m.map(|_| Msg { conn, slot }));
                let mut reply = Response::new(replies);
                if let Some(owner) = owner.filter(|&owner| owner != u64::from(slot)) {
                    reply
                        .metadata_mut()
                        .insert("compio-owner-slot", owner.to_string().parse().unwrap());
                }
                Ok(reply)
            })
            .await
    }
}

/// What the front saw. `None` is the ordinary connection, `Some(k)` a
/// connection steered to slot `k`.
#[derive(Default)]
struct Seen {
    /// The slots the CONNECTs asked for, in order.
    connects: Vec<u32>,
    /// Open connections.
    open: HashMap<Option<u32>, usize>,
    /// The most connections open at once.
    peak: HashMap<Option<u32>, usize>,
}

/// The steering front, and the backends behind it.
struct Front {
    addr: SocketAddr,
    seen: Rc<RefCell<Seen>>,
    backends: Vec<common::Running>,
    _accepting: rt::JoinHandle<()>,
}

impl Front {
    async fn start(slots: u32) -> Front {
        let mut backends = Vec::new();
        for slot in 0..slots {
            let server = Server::builder().max_concurrent_streams(STREAMS);
            backends.push(common::start(Backend { slot }, server).await);
        }
        let addrs: Rc<Vec<SocketAddr>> = Rc::new(backends.iter().map(|b| b.addr).collect());
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Rc::new(RefCell::new(Seen::default()));
        let log = seen.clone();
        let accepting = rt::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                rt::spawn(front(stream, addrs.clone(), log.clone())).detach();
            }
        });
        Front {
            addr,
            seen,
            backends,
            _accepting: accepting,
        }
    }

    /// The slots the CONNECTs asked for, in order.
    fn connects(&self) -> Vec<u32> {
        self.seen.borrow().connects.clone()
    }

    /// CONNECTs to `slot` so far.
    fn connects_to(&self, slot: u32) -> usize {
        self.connects().iter().filter(|&&k| k == slot).count()
    }

    fn open(&self, to: Option<u32>) -> usize {
        self.seen.borrow().open.get(&to).copied().unwrap_or(0)
    }

    fn peak(&self, to: Option<u32>) -> usize {
        self.seen.borrow().peak.get(&to).copied().unwrap_or(0)
    }

    async fn stop(self) {
        for backend in self.backends {
            backend.shutdown().await;
        }
    }
}

/// Counts a connection as open while the front pipes it.
struct Counted {
    seen: Rc<RefCell<Seen>>,
    to: Option<u32>,
}

impl Counted {
    fn new(seen: Rc<RefCell<Seen>>, to: Option<u32>) -> Counted {
        {
            let mut s = seen.borrow_mut();
            let open = s.open.entry(to).or_default();
            *open += 1;
            let open = *open;
            let peak = s.peak.entry(to).or_default();
            *peak = (*peak).max(open);
        }
        Counted { seen, to }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        *self.seen.borrow_mut().open.get_mut(&self.to).unwrap() -= 1;
    }
}

async fn front(mut client: rt::TcpStream, backends: Rc<Vec<SocketAddr>>, seen: Rc<RefCell<Seen>>) {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        if head.len() >= 8 && !head.starts_with(b"CONNECT ") {
            break;
        }
        if head.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        match client.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let (to, rest) = if head.starts_with(b"CONNECT ") {
        let end = head.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let rest = head.split_off(end);
        let line = String::from_utf8(head).unwrap();
        let slot: u32 = line
            .strip_prefix("CONNECT slot-")
            .and_then(|t| t.split(':').next())
            .and_then(|k| k.parse().ok())
            .expect("a steering request");
        seen.borrow_mut().connects.push(slot);
        if (slot as usize) >= backends.len() {
            return;
        }
        let ok = format!("HTTP/1.1 200 OK\r\nX-Slot-Id: {slot}\r\n\r\n");
        if client.write_all(ok.as_bytes()).await.is_err() {
            return;
        }
        (Some(slot), rest)
    } else {
        (None, head)
    };
    let Ok(mut server) = rt::TcpStream::connect(backends[to.unwrap_or(0) as usize]).await else {
        return;
    };
    if server.write_all(&rest).await.is_err() {
        return;
    }
    let _counted = Counted::new(seen, to);
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match shard(metadata) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Here,
    }
}

/// A slot-aware channel to `front`; `limit` sets
/// `max_connections_per_address` (`None`: the default).
fn channel(front: &Front, limit: Option<usize>) -> SlotAwareChannel {
    let mut endpoint = Endpoint::from_shared(format!("http://{}", front.addr)).unwrap();
    if let Some(limit) = limit {
        endpoint = endpoint.max_connections_per_address(limit);
    }
    SlotAwareChannel::new(endpoint).route_by(by_shard)
}

/// Where a call went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct On {
    slot: u32,
    /// The owner slot the reply named: `None` on a steered connection to
    /// the owner.
    hint: Option<u32>,
    /// Its connection.
    conn: i64,
}

/// A call held open.
struct Held {
    responses: Streaming<Msg>,
    stop: Trigger,
    on: On,
}

impl Held {
    /// Ends the call, which ends OK.
    async fn finish(mut self) {
        self.stop.fire();
        assert!(self.responses.message().await.unwrap().is_none());
    }
}

/// One request message, then the end of the requests once `stop` fires.
fn one_then_wait(stop: Trigger) -> impl Stream<Item = Msg> {
    futures_util::stream::unfold((true, Some(stop)), |(first, stop)| async move {
        if first {
            return Some((Msg::default(), (false, stop)));
        }
        stop?.wait().await;
        None
    })
}

/// Opens a call for `key` (none: an unkeyed call) and waits for its first
/// answer; it stays open until finished.
async fn hold(c: &Client<SlotAwareChannel>, key: Option<u64>) -> Held {
    let stop = Trigger::default();
    let mut req = Request::new(one_then_wait(stop.clone()));
    if let Some(key) = key {
        req.metadata_mut()
            .insert("shard-id", key.to_string().parse().unwrap());
    }
    let resp = c
        .streaming(req, "/test.Limit/Hold", Codec::default())
        .await
        .unwrap();
    let hint = resp
        .metadata()
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    let mut responses = resp.into_inner();
    let reply = responses.message().await.unwrap().unwrap();
    Held {
        responses,
        stop,
        on: On {
            slot: reply.slot,
            hint,
            conn: reply.conn,
        },
    }
}

/// Opens a call for `key` in a task of its own: it may wait for a stream.
/// `started` is set once its first answer is in.
fn hold_later(
    c: &Client<SlotAwareChannel>,
    key: Option<u64>,
) -> (rt::JoinHandle<Held>, Rc<Cell<bool>>) {
    let started = Rc::new(Cell::new(false));
    let task = {
        let (c, started) = (c.clone(), started.clone());
        rt::spawn(async move {
            let held = hold(&c, key).await;
            started.set(true);
            held
        })
    };
    (task, started)
}

/// Calls for `key` until one comes on a connection steered to its owner.
async fn until_steered(c: &Client<SlotAwareChannel>, key: u64) -> On {
    rt::timeout(Duration::from_secs(10), async {
        loop {
            let held = hold(c, Some(key)).await;
            let on = held.on;
            held.finish().await;
            if on.hint.is_none() {
                return on;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("calls move to a steered connection")
}

/// The number of calls on each connection, by connection.
fn per_connection(calls: &[Held]) -> BTreeMap<i64, usize> {
    let mut per = BTreeMap::new();
    for call in calls {
        *per.entry(call.on.conn).or_insert(0) += 1;
    }
    per
}

async fn finish_all(calls: Vec<Held>) {
    for call in calls {
        call.finish().await;
    }
}

#[test]
fn by_default_one_steered_connection_per_slot_however_many_calls() {
    rt::test(|| async {
        let front = Front::start(2).await;
        let channel = channel(&front, None);
        let c = Client::new(channel.clone());
        let steered = until_steered(&c, 1).await;
        assert_eq!(steered.slot, 1);
        // Many calls one after another: one connection.
        for _ in 0..20 {
            let held = hold(&c, Some(1)).await;
            assert_eq!(held.on.conn, steered.conn);
            held.finish().await;
        }
        // Fill its streams: the next calls wait for a stream there rather
        // than open another connection to slot 1.
        let mut calls = Vec::new();
        for _ in 0..STREAMS {
            calls.push(hold(&c, Some(1)).await);
        }
        let waiting: Vec<_> = (0..4).map(|_| hold_later(&c, Some(1))).collect();
        rt::sleep(SETTLE).await;
        assert!(
            waiting.iter().all(|(_, started)| !started.get()),
            "past the stream limit, calls wait for a stream"
        );
        assert_eq!(front.connects(), [1], "one CONNECT, to slot 1");
        assert_eq!(front.peak(Some(1)), 1);
        // As streams end, the waiting calls go on the same connection, in
        // no set order: finish whichever got a stream.
        finish_all(calls).await;
        let mut waiting = waiting;
        while !waiting.is_empty() {
            let want = waiting.len().min(STREAMS as usize);
            rt::timeout(Duration::from_secs(5), async {
                while waiting.iter().filter(|(_, started)| started.get()).count() < want {
                    rt::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("waiting calls get a stream");
            let (ready, rest): (Vec<_>, Vec<_>) =
                waiting.into_iter().partition(|(_, started)| started.get());
            waiting = rest;
            let mut calls = Vec::new();
            for (task, _) in ready {
                let held = task.await.unwrap();
                assert_eq!(held.on, steered);
                calls.push(held);
            }
            finish_all(calls).await;
        }
        assert_eq!(front.connects(), [1]);
        assert_eq!(front.peak(Some(1)), 1);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn an_extra_steered_connection_opens_only_when_every_one_to_the_slot_is_full() {
    rt::test(|| async {
        const LIMIT: usize = 3;
        let front = Front::start(2).await;
        let channel = channel(&front, Some(LIMIT));
        let c = Client::new(channel.clone());
        let steered = until_steered(&c, 1).await;
        let mut calls = Vec::new();
        // Up to the stream limit, the first connection takes every call.
        for _ in 0..STREAMS {
            calls.push(hold(&c, Some(1)).await);
        }
        rt::sleep(SETTLE).await;
        assert!(calls.iter().all(|call| call.on == steered));
        assert_eq!(front.connects(), [1], "no extra before it is full");
        assert_eq!(front.open(Some(1)), 1);
        // Each further connection opens when every one before it is full,
        // and steers to slot 1 too.
        for opened in 2..=LIMIT {
            let next = hold(&c, Some(1)).await;
            assert_eq!((next.on.slot, next.on.hint), (1, None), "lands on slot 1");
            assert!(
                calls.iter().all(|call| call.on.conn != next.on.conn),
                "a new connection"
            );
            calls.push(next);
            // The new one isn't full: the next call joins it.
            let more = hold(&c, Some(1)).await;
            assert_eq!(more.on, calls.last().unwrap().on);
            calls.push(more);
            rt::sleep(SETTLE).await;
            assert_eq!(
                front.connects(),
                vec![1; opened],
                "each sends CONNECT slot-1"
            );
            assert_eq!(front.open(Some(1)), opened);
        }
        // At the limit, with every connection full, a call waits for a
        // stream instead of opening one more.
        let per = per_connection(&calls);
        assert_eq!(per.len(), LIMIT);
        assert!(per.values().all(|&n| n == STREAMS as usize), "{per:?}");
        let (waiting, started) = hold_later(&c, Some(1));
        rt::sleep(SETTLE).await;
        assert!(!started.get(), "past the limit, a call waits for a stream");
        assert_eq!(front.connects(), vec![1; LIMIT]);
        assert_eq!(front.peak(Some(1)), LIMIT, "never more than the limit");
        // A stream ending lets it go, on that call's connection.
        let freed = calls.remove(0);
        let freed_on = freed.on;
        freed.finish().await;
        let late = rt::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the waiting call gets a stream")
            .unwrap();
        assert_eq!(late.on, freed_on);
        calls.push(late);
        finish_all(calls).await;
        assert_eq!(front.peak(Some(1)), LIMIT);
        assert_eq!(front.peak(Some(0)), 0, "nothing steered to slot 0");
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn each_slot_has_its_own_limit() {
    rt::test(|| async {
        const LIMIT: usize = 2;
        let front = Front::start(3).await;
        let channel = channel(&front, Some(LIMIT));
        let c = Client::new(channel.clone());
        let on1 = until_steered(&c, 1).await;
        let on2 = until_steered(&c, 2).await;
        assert_eq!((on1.slot, on2.slot), (1, 2));
        // Fill slot 1 to its limit: slot 2 keeps its one connection.
        let mut slot1 = Vec::new();
        for _ in 0..LIMIT * STREAMS as usize {
            slot1.push(hold(&c, Some(1)).await);
        }
        assert!(slot1.iter().all(|call| call.on.slot == 1));
        rt::sleep(SETTLE).await;
        assert_eq!(front.open(Some(1)), LIMIT);
        assert_eq!(front.connects_to(1), LIMIT);
        assert_eq!(
            front.connects_to(2),
            1,
            "filling slot 1 opens nothing to slot 2"
        );
        assert_eq!(front.peak(Some(2)), 1);
        // Slot 2 still grows to its own limit, though slot 1 is at its
        // limit: the limit is per (address, slot), not shared.
        let mut slot2 = Vec::new();
        for _ in 0..LIMIT * STREAMS as usize {
            slot2.push(hold(&c, Some(2)).await);
        }
        assert!(
            slot2
                .iter()
                .all(|call| (call.on.slot, call.on.hint) == (2, None))
        );
        assert!(slot2.iter().any(|call| call.on.conn == on2.conn));
        let per = per_connection(&slot2);
        assert_eq!(per.len(), LIMIT, "{per:?}");
        rt::sleep(SETTLE).await;
        assert_eq!(front.open(Some(2)), LIMIT);
        assert_eq!(front.connects_to(2), LIMIT);
        // And slot 1 didn't change.
        assert_eq!(front.connects_to(1), LIMIT);
        assert_eq!(front.peak(Some(1)), LIMIT);
        let conns1: BTreeSet<i64> = slot1.iter().map(|call| call.on.conn).collect();
        let conns2: BTreeSet<i64> = slot2.iter().map(|call| call.on.conn).collect();
        assert!(conns1.is_disjoint(&conns2));
        finish_all(slot1).await;
        finish_all(slot2).await;
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn the_ordinary_connection_follows_the_per_address_limit_on_its_own() {
    rt::test(|| async {
        const LIMIT: usize = 2;
        let front = Front::start(2).await;
        let channel = channel(&front, Some(LIMIT));
        let c = Client::new(channel.clone());
        until_steered(&c, 1).await;
        // Fill slot 1's steered connections to the limit.
        let mut steered = Vec::new();
        for _ in 0..LIMIT * STREAMS as usize {
            steered.push(hold(&c, Some(1)).await);
        }
        rt::sleep(SETTLE).await;
        assert_eq!(front.open(Some(1)), LIMIT);
        // Unkeyed calls take the ordinary connection, which has its own
        // limit: the steered connections don't count against it.
        let ordinary_before = front.peak(None);
        assert_eq!(ordinary_before, 1, "one ordinary connection so far");
        let mut ordinary = Vec::new();
        for _ in 0..STREAMS {
            ordinary.push(hold(&c, None).await);
        }
        rt::sleep(SETTLE).await;
        assert_eq!(front.open(None), 1, "no extra before it is full");
        for _ in 0..STREAMS {
            ordinary.push(hold(&c, None).await);
        }
        assert!(
            ordinary
                .iter()
                .all(|call| (call.on.slot, call.on.hint) == (0, None))
        );
        let per = per_connection(&ordinary);
        assert_eq!(per.len(), LIMIT, "{per:?}");
        assert!(per.values().all(|&n| n == STREAMS as usize), "{per:?}");
        // Past it, an unkeyed call waits for a stream.
        let (waiting, started) = hold_later(&c, None);
        rt::sleep(SETTLE).await;
        assert!(!started.get(), "past the limit, an unkeyed call waits");
        assert_eq!(front.peak(None), LIMIT);
        // Steering to slot 1 didn't change.
        assert_eq!(front.connects(), vec![1; LIMIT]);
        assert_eq!(front.peak(Some(1)), LIMIT);
        let freed = ordinary.remove(0);
        freed.finish().await;
        let late = rt::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the waiting call gets a stream")
            .unwrap();
        ordinary.push(late);
        finish_all(ordinary).await;
        finish_all(steered).await;
        assert_eq!(front.peak(None), LIMIT);
        channel.shutdown();
        front.stop().await;
    });
}
