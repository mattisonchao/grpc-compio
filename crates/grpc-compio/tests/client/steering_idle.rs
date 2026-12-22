//! `SlotAwareChannel`: a connection steered to a server slot closes once it
//! has had no streams for the steered idle time (30 s; shortened here),
//! every one of them, the first per slot too, and opens again when a call
//! for that slot comes. The ordinary connection keeps the channel's own
//! idle timeout, and a close never fails a call.
//!
//! The server is a small steering front, as in `steering.rs`: it answers
//! `CONNECT slot-K` and pipes the connection to the backend that plays slot
//! K, and counts the connections open to each slot. A connection without
//! `CONNECT` goes to slot 0, as the ordinary connection. Key `k` is owned by
//! slot `k % slots`; a backend names the owner in `compio-owner-slot` when a
//! call for another slot's key reaches it.
//!
//!

use crate::common;

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The steered idle time the tests use, in place of 30 s.
const IDLE: Duration = Duration::from_millis(400);

/// How long a close may take past its due time on a loaded machine.
const SLACK: Duration = Duration::from_secs(5);

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The request: unary, how long to wait in ms; streaming, how many
    /// messages. The reply: the port the call came from, which names its
    /// connection.
    #[prost(int64, tag = "1")]
    value: i64,
    /// The reply: the slot that answered.
    #[prost(uint32, tag = "2")]
    slot: u32,
    /// The streaming request: the gap between messages, in ms.
    #[prost(uint64, tag = "3")]
    gap: u64,
}

type Codec = ProstCodec<Msg, Msg>;

/// One backend: plays server slot `slot` of `slots`.
struct Backend {
    slot: u32,
    slots: u32,
}

impl NamedService for Backend {
    const NAME: &'static str = "test.Idle";
}

fn shard(metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

/// The owner slot of the call's key, when it isn't `slot`.
fn other_owner(slot: u32, slots: u32, metadata: &MetadataMap) -> Option<u32> {
    let owner = (shard(metadata)? % u64::from(slots)) as u32;
    (owner != slot).then_some(owner)
}

impl Service for Backend {
    async fn call(&self, call: Call) -> Status {
        let (slot, slots) = (self.slot, self.slots);
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Idle/Watch" => {
                grpc.server_streaming(call, |req: Request<Msg>| async move {
                    let owner = other_owner(slot, slots, req.metadata());
                    let port = req.remote_addr().map_or(0, |addr| addr.port());
                    let Msg { value, gap, .. } = req.into_inner();
                    let stream = futures_util::stream::unfold(0, move |i| async move {
                        if i >= value {
                            return None;
                        }
                        if i > 0 {
                            rt::sleep(Duration::from_millis(gap)).await;
                        }
                        let msg = Msg {
                            value: i64::from(port),
                            slot,
                            gap: 0,
                        };
                        Some((Ok::<_, Status>(msg), i + 1))
                    });
                    let mut reply = Response::new(Box::pin(stream));
                    if let Some(owner) = owner {
                        reply
                            .metadata_mut()
                            .insert("compio-owner-slot", owner.to_string().parse().unwrap());
                    }
                    Ok(reply)
                })
                .await
            }
            _ => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let owner = other_owner(slot, slots, req.metadata());
                    let port = req.remote_addr().map_or(0, |addr| addr.port());
                    let wait = req.into_inner().value;
                    if wait > 0 {
                        rt::sleep(Duration::from_millis(wait as u64)).await;
                    }
                    let mut reply = Response::new(Msg {
                        value: i64::from(port),
                        slot,
                        gap: 0,
                    });
                    if let Some(owner) = owner {
                        reply
                            .metadata_mut()
                            .insert("compio-owner-slot", owner.to_string().parse().unwrap());
                    }
                    Ok(reply)
                })
                .await
            }
        }
    }
}

/// What the front saw.
#[derive(Default)]
struct Seen {
    /// The slots CONNECTs asked for, in order.
    connects: Vec<u32>,
    /// Open connections steered to each slot.
    open: HashMap<u32, usize>,
    /// The most steered connections each slot had open at once.
    peak: HashMap<u32, usize>,
    /// Open ordinary connections.
    ordinary: usize,
    /// Ordinary connections ever opened.
    ordinary_opened: usize,
}

/// The steering front, and the backends behind it.
struct Front {
    addr: SocketAddr,
    seen: Rc<RefCell<Seen>>,
    backends: Vec<common::Running>,
    _accepting: rt::JoinHandle<()>,
}

impl Front {
    async fn start(slots: u32, server: fn() -> Server) -> Front {
        let mut backends = Vec::new();
        for slot in 0..slots {
            backends.push(common::start(Backend { slot, slots }, server()).await);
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

    fn connects(&self) -> Vec<u32> {
        self.seen.borrow().connects.clone()
    }

    fn open(&self, slot: u32) -> usize {
        self.seen.borrow().open.get(&slot).copied().unwrap_or(0)
    }

    fn peak(&self, slot: u32) -> usize {
        self.seen.borrow().peak.get(&slot).copied().unwrap_or(0)
    }

    fn ordinary(&self) -> usize {
        self.seen.borrow().ordinary
    }

    fn ordinary_opened(&self) -> usize {
        self.seen.borrow().ordinary_opened
    }

    /// Waits until no connection to `slot` is open; panics after `within`.
    async fn until_closed(&self, slot: u32, within: Duration) {
        rt::timeout(within, async {
            while self.open(slot) > 0 {
                rt::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the connections steered to slot {slot} close"));
    }

    async fn stop(self) {
        for backend in self.backends {
            backend.shutdown().await;
        }
    }
}

/// Counts a connection as open while it lives.
struct Counted {
    seen: Rc<RefCell<Seen>>,
    /// The slot it was steered to; `None` for an ordinary connection.
    slot: Option<u32>,
}

impl Counted {
    fn new(seen: Rc<RefCell<Seen>>, slot: Option<u32>) -> Counted {
        {
            let mut s = seen.borrow_mut();
            match slot {
                Some(slot) => {
                    let open = s.open.entry(slot).or_default();
                    *open += 1;
                    let open = *open;
                    let peak = s.peak.entry(slot).or_default();
                    *peak = (*peak).max(open);
                }
                None => {
                    s.ordinary += 1;
                    s.ordinary_opened += 1;
                }
            }
        }
        Counted { seen, slot }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        let mut s = self.seen.borrow_mut();
        match self.slot {
            Some(slot) => *s.open.get_mut(&slot).unwrap() -= 1,
            None => s.ordinary -= 1,
        }
    }
}

async fn front(mut client: rt::TcpStream, backends: Rc<Vec<SocketAddr>>, seen: Rc<RefCell<Seen>>) {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    while head.len() < b"CONNECT ".len() || head.starts_with(b"CONNECT ") {
        if head.starts_with(b"CONNECT ") && head.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        match client.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let (slot, rest) = if head.starts_with(b"CONNECT ") {
        let end = head.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let rest = head.split_off(end);
        let head = String::from_utf8(head).unwrap();
        let slot: u32 = head
            .lines()
            .next()
            .and_then(|line| line.strip_prefix("CONNECT slot-"))
            .and_then(|t| t.split(':').next())
            .and_then(|k| k.parse().ok())
            .expect("a steering request");
        seen.borrow_mut().connects.push(slot);
        let ok = format!("HTTP/1.1 200 OK\r\nX-Slot-Id: {slot}\r\n\r\n");
        if client.write_all(ok.as_bytes()).await.is_err() {
            return;
        }
        (Some(slot), rest)
    } else {
        (None, head)
    };
    let Ok(mut server) = rt::TcpStream::connect(backends[slot.unwrap_or(0) as usize]).await else {
        return;
    };
    let _counted = Counted::new(seen, slot);
    if server.write_all(&rest).await.is_err() {
        return;
    }
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match shard(metadata) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Here,
    }
}

fn plain() -> Server {
    Server::builder()
}

fn two_streams() -> Server {
    Server::builder().max_concurrent_streams(2)
}

fn endpoint(front: &Front) -> Endpoint {
    Endpoint::from_shared(format!("http://{}", front.addr)).unwrap()
}

/// A slot-aware channel over `endpoint` whose steered connections close
/// after [`IDLE`] without streams.
fn channel_over(endpoint: Endpoint, idle: Duration) -> SlotAwareChannel {
    SlotAwareChannel::new(endpoint)
        .route_by(by_shard)
        .steered_idle_timeout(idle)
}

fn channel(front: &Front) -> SlotAwareChannel {
    channel_over(endpoint(front), IDLE)
}

/// What a call answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Answered {
    slot: u32,
    /// The owner slot the reply named.
    hint: Option<u32>,
    /// The port the call came from at its backend: its connection.
    conn: i64,
}

fn keyed(key: u64, msg: Msg) -> Request<Msg> {
    let mut req = Request::new(msg);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

fn hint_of(metadata: &MetadataMap) -> Option<u32> {
    metadata
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().parse().unwrap())
}

/// Calls for `key`, waiting `wait` ms at the server.
async fn call(c: &Client<SlotAwareChannel>, key: u64, wait: i64) -> Result<Answered, Status> {
    let req = keyed(
        key,
        Msg {
            value: wait,
            ..Msg::default()
        },
    );
    let reply = c.unary(req, "/test.Idle/Call", Codec::default()).await?;
    let hint = hint_of(reply.metadata());
    let reply = reply.into_inner();
    Ok(Answered {
        slot: reply.slot,
        hint,
        conn: reply.value,
    })
}

/// Calls for `key` until one comes on a connection steered to its owner,
/// which answers without a hint.
async fn until_steered(c: &Client<SlotAwareChannel>, key: u64) -> Answered {
    rt::timeout(Duration::from_secs(10), async {
        loop {
            let answered = call(c, key, 0).await.unwrap();
            if answered.hint.is_none() {
                return answered;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("calls move to a steered connection")
}

/// Asserts the close came no sooner than about [`IDLE`] after `since`.
fn assert_idle_since(since: std::time::Instant) {
    let idle = rt::now() - since;
    assert!(
        idle >= IDLE * 3 / 4,
        "closed {idle:?} after its last stream"
    );
}

#[test]
fn a_steered_connection_closes_when_idle_and_the_ordinary_stays() {
    rt::test(|| async {
        let front = Front::start(2, plain).await;
        let channel = channel(&front);
        let c = Client::new(channel.clone());
        let first = call(&c, 1, 0).await.unwrap();
        assert_eq!((first.slot, first.hint), (0, Some(1)));
        until_steered(&c, 1).await;
        let last = rt::now();
        assert_eq!(front.open(1), 1);
        rt::sleep(IDLE / 3).await;
        assert_eq!(front.open(1), 1, "still open before the idle time");
        front.until_closed(1, IDLE + SLACK).await;
        assert_idle_since(last);
        // The ordinary connection keeps the channel's 30 min idle timeout.
        rt::sleep(IDLE).await;
        assert_eq!(front.ordinary(), 1);
        assert_eq!(front.ordinary_opened(), 1);
        let ordinary = call(&c, 0, 0).await.unwrap();
        assert_eq!((ordinary.slot, ordinary.conn), (0, first.conn));
        assert_eq!(front.connects(), [1]);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn every_steered_connection_closes_the_first_per_slot_too() {
    rt::test(|| async {
        let front = Front::start(3, two_streams).await;
        let channel = channel_over(endpoint(&front).max_connections_per_address(2), IDLE);
        let c = Client::new(channel.clone());
        for key in [1, 2] {
            call(&c, key, 0).await.unwrap();
            until_steered(&c, key).await;
        }
        // A loaded machine can stretch a pause above past IDLE, so a
        // steered connection may have closed and opened again before the
        // batch while the proxy still counted the old one: what the batch
        // opens is counted from here (#174).
        let opened = |slot: u32| front.connects().iter().filter(|c| **c == slot).count();
        let slot_2_before = opened(2);
        // Slow calls fill slot 1's first connection; a second one opens.
        // Slow enough that all six are open at once even on a loaded
        // machine, where 300 ms let the first ones end before the last
        // started (#174).
        let calls = (0..6).map(|_| call(&c, 1, 3000));
        for answered in futures_util::future::join_all(calls).await {
            let answered = answered.unwrap();
            assert!(
                answered.slot == 1 || answered.hint == Some(1),
                "{answered:?}"
            );
        }
        assert!(front.peak(1) >= 2, "an extra connection to slot 1");
        // Slot 2 had no calls in the batch, so its connection may already
        // be closing; the batch opened none to it.
        assert_eq!(opened(2), slot_2_before, "no connection to slot 2");
        // With no streams, every one of them closes: the extra, and the
        // first to each slot.
        front.until_closed(1, IDLE + SLACK).await;
        front.until_closed(2, IDLE + SLACK).await;
        assert_eq!(front.ordinary(), 1, "the ordinary connection stays");
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn a_hint_after_the_close_reopens_the_steered_connection() {
    rt::test(|| async {
        let front = Front::start(3, plain).await;
        let channel = channel(&front);
        let c = Client::new(channel.clone());
        call(&c, 1, 0).await.unwrap();
        let before = until_steered(&c, 1).await;
        front.until_closed(1, IDLE + SLACK).await;
        // Key 4 is owned by slot 1 too: its first call hops, and its hint
        // names slot 1 again.
        let hop = call(&c, 4, 0).await.unwrap();
        assert_eq!((hop.slot, hop.hint), (0, Some(1)));
        let after = until_steered(&c, 4).await;
        assert_eq!(after.slot, 1);
        assert_ne!(after.conn, before.conn, "a new connection to slot 1");
        assert_eq!(front.connects(), [1, 1]);
        assert_eq!(front.open(1), 1);
        // Later calls for slot 1's keys use it.
        for key in [1, 4, 7] {
            let answered = call(&c, key, 0).await.unwrap();
            if key == 7 {
                // Not learned yet: the ordinary connection, then the hint.
                assert_eq!(answered.hint, Some(1));
                continue;
            }
            assert_eq!(answered, after);
        }
        assert_eq!(until_steered(&c, 7).await, after);
        assert_eq!(front.connects(), [1, 1]);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn an_open_stream_keeps_a_steered_connection_open() {
    rt::test(|| async {
        let front = Front::start(2, plain).await;
        let channel = channel(&front);
        let c = Client::new(channel.clone());
        call(&c, 1, 0).await.unwrap();
        let steered = until_steered(&c, 1).await;
        // A server stream lasting several idle times, on slot 1's
        // connection.
        let gap = IDLE / 4;
        let req = keyed(
            1,
            Msg {
                value: 16,
                gap: gap.as_millis() as u64,
                ..Msg::default()
            },
        );
        let reply = c
            .server_streaming(req, "/test.Idle/Watch", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint_of(reply.metadata()), None, "steered");
        let started = rt::now();
        let mut messages = reply.into_inner();
        let mut got = 0;
        while let Some(msg) = messages.next().await {
            let msg = msg.unwrap();
            assert_eq!((msg.slot, msg.value), (1, steered.conn));
            assert_eq!(front.open(1), 1, "open while the stream is");
            got += 1;
        }
        drop(messages);
        let ended = rt::now();
        assert_eq!(got, 16);
        assert!(
            ended - started >= IDLE * 3,
            "the stream outlived the idle time"
        );
        assert_eq!(front.connects(), [1], "never closed under the stream");
        // The idle clock starts again when the last stream ends.
        rt::sleep(IDLE / 3).await;
        assert_eq!(front.open(1), 1, "still open just after the stream");
        front.until_closed(1, IDLE + SLACK).await;
        assert_idle_since(ended);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn calls_around_the_close_never_fail() {
    rt::test(|| async {
        let front = Front::start(2, plain).await;
        let idle = Duration::from_millis(150);
        let channel = channel_over(endpoint(&front), idle);
        let c = Client::new(channel.clone());
        call(&c, 1, 0).await.unwrap();
        until_steered(&c, 1).await;
        // Calls spaced around the idle time land while the connection
        // closes, just after, and just before: each succeeds, on slot 1 or
        // by a hop.
        for i in 0..40u64 {
            let pause = idle - Duration::from_millis(20) + Duration::from_millis(i % 9 * 5);
            rt::sleep(pause).await;
            let answers =
                futures_util::future::join_all([call(&c, 1, 0), call(&c, 1, 20), call(&c, 1, 0)])
                    .await;
            for answered in answers {
                let answered = answered.unwrap_or_else(|status| panic!("call {i}: {status}"));
                assert!(
                    answered.slot == 1 || (answered.slot == 0 && answered.hint == Some(1)),
                    "call {i}: {answered:?}"
                );
            }
        }
        assert!(
            front.connects().len() >= 2,
            "the connection closed and reopened"
        );
        assert!(front.connects().iter().all(|&slot| slot == 1));
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn the_channel_idle_timeout_applies_to_the_ordinary_connection_only() {
    rt::test(|| async {
        let front = Front::start(2, plain).await;
        let ordinary_idle = Duration::from_millis(300);
        let steered_idle = Duration::from_secs(30);
        let endpoint = endpoint(&front).idle_timeout(ordinary_idle);
        let channel = channel_over(endpoint, steered_idle);
        let c = Client::new(channel.clone());
        call(&c, 1, 0).await.unwrap();
        let steered = until_steered(&c, 1).await;
        // Calls for slot 1 keep going on its steered connection; the
        // ordinary connection gets none, and goes idle after its 300 ms.
        rt::timeout(SLACK, async {
            while front.ordinary() > 0 {
                assert_eq!(call(&c, 1, 0).await.unwrap(), steered);
                rt::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the ordinary connection goes idle");
        // With no calls at all, the steered connection outlives the
        // channel's idle timeout several times over.
        rt::sleep(ordinary_idle * 3).await;
        assert_eq!(front.open(1), 1, "the steered connection stays open");
        assert_eq!(call(&c, 1, 0).await.unwrap(), steered);
        assert_eq!(front.connects(), [1]);
        // A call without a key wakes the ordinary connection.
        let plain_call = c
            .unary(
                Request::new(Msg::default()),
                "/test.Idle/Call",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(plain_call.slot, 0);
        assert_eq!(front.ordinary_opened(), 2);
        channel.shutdown();
        front.stop().await;
    });
}
