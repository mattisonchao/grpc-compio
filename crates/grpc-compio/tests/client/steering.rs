//! `SlotAwareChannel` steering: once a hint names a call's owner slot K,
//! the channel opens a connection with `CONNECT slot-K` and sends K's calls
//! there (see the slot-routing wire spec).
//!
//! The server here is a small steering front written in this file: it reads
//! a connection's first bytes, answers `CONNECT slot-K` as the test asks
//! (accept, refuse, or name another slot in `X-Slot-Id`), and pipes the
//! connection to the backend that plays slot K. A connection that doesn't
//! start with `CONNECT` goes to slot 0, as the ordinary connection. Each
//! backend owns the key equal to its slot number, and names the owner in
//! `compio-owner-slot` when a call for another slot's key reaches it, as a
//! routing server does after a hand-off.
//!
//! The front, `channel`, `call` and `until_steered` are
//! shared with `steering_idle.rs` and `steering_limit.rs`.

use crate::common;

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status, rt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

mod fallback;
mod owner;
mod proxied;
mod requests;

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Msg {
    /// The request: how long to wait, in ms. The reply: the port the call
    /// came from, which names its connection.
    #[prost(int64, tag = "1")]
    value: i64,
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
    const NAME: &'static str = "test.Steer";
}

fn shard(metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

/// The request metadata a reply echoes: the values of `x-many`, and
/// `authorization`.
fn echoed(metadata: &MetadataMap) -> MetadataMap {
    let mut echoed = MetadataMap::new();
    for key in ["x-many", "authorization"] {
        for value in metadata.get_all(key) {
            echoed.append(key, value.clone());
        }
    }
    echoed
}

impl Service for Backend {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                let owner = shard(req.metadata());
                let port = req.remote_addr().map_or(0, |addr| addr.port());
                // Echoed, for the tests of what a call carries.
                let echoed = echoed(req.metadata());
                let wait = req.into_inner().value;
                if wait > 0 {
                    rt::sleep(Duration::from_millis(wait as u64)).await;
                }
                let mut reply = Response::new(Msg {
                    value: i64::from(port),
                    slot,
                });
                *reply.metadata_mut() = echoed;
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

/// How the front answers `CONNECT slot-K` for one K.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    /// Serves it on slot K (the default).
    Accept,
    /// `400` and close.
    Refuse,
    /// `204`, a 2xx other than the `200` the wire spec asks for, and close.
    NoContent,
    /// Serves it on this slot, and says so in `X-Slot-Id`.
    ServeOn(u32),
}

/// What the front saw.
#[derive(Default)]
pub(crate) struct Seen {
    /// The CONNECT request lines, in order.
    pub(crate) connects: Vec<String>,
    /// Open connections steered to each slot.
    pub(crate) open: HashMap<u32, usize>,
    /// The most steered connections each slot had open at once.
    pub(crate) peak: HashMap<u32, usize>,
    /// Open ordinary connections.
    pub(crate) ordinary: usize,
}

/// The steering front, and the backends behind it.
pub(crate) struct Front {
    pub(crate) addr: SocketAddr,
    pub(crate) seen: Rc<RefCell<Seen>>,
    pub(crate) backends: Vec<common::Running>,
    /// Each backend's port, held for the test, so a backend can stop and
    /// start again there with no other test taking it meanwhile (#188).
    pub(crate) ports: Vec<common::HeldPort>,
    _accepting: rt::JoinHandle<()>,
}

impl Front {
    /// A front over `slots` backends, each built with `server`, answering
    /// CONNECT as `answers` says (accepting the slots it doesn't name).
    pub(crate) async fn start(
        slots: u32,
        server: fn() -> Server,
        answers: &[(u32, Answer)],
    ) -> Front {
        let (mut backends, mut ports) = (Vec::new(), Vec::new());
        for slot in 0..slots {
            let port = common::HeldPort::new().await;
            backends.push(common::start_on(
                port.listener().await,
                Backend { slot },
                server(),
            ));
            ports.push(port);
        }
        let addrs: Rc<Vec<SocketAddr>> = Rc::new(backends.iter().map(|b| b.addr).collect());
        let answers: Rc<HashMap<u32, Answer>> = Rc::new(answers.iter().copied().collect());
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
                let serve = front(stream, addrs.clone(), answers.clone(), log.clone());
                rt::spawn(serve).detach();
            }
        });
        Front {
            addr,
            seen,
            backends,
            ports,
            _accepting: accepting,
        }
    }

    /// The slots the CONNECTs it got asked for, in order.
    pub(crate) fn connects(&self) -> Vec<u32> {
        self.seen
            .borrow()
            .connects
            .iter()
            .map(|line| {
                let target = line.split(' ').nth(1).unwrap();
                let slot = target.strip_prefix("slot-").unwrap();
                slot.split(':').next().unwrap().parse().unwrap()
            })
            .collect()
    }

    pub(crate) fn open(&self, slot: u32) -> usize {
        self.seen.borrow().open.get(&slot).copied().unwrap_or(0)
    }

    pub(crate) fn peak(&self, slot: u32) -> usize {
        self.seen.borrow().peak.get(&slot).copied().unwrap_or(0)
    }

    pub(crate) async fn stop(self) {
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
                None => s.ordinary += 1,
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

/// The client's side of a connection through the front: counted open
/// until the client closes it (its read side ends), whatever the backend
/// does with the half-closed connection.
struct Watched {
    io: rt::TcpStream,
    counted: Option<Counted>,
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.io).poll_read(cx, buf);
        match &polled {
            Poll::Ready(Ok(())) if buf.filled().len() == before => self.counted = None,
            Poll::Ready(Err(_)) => self.counted = None,
            _ => {}
        }
        polled
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

async fn front(
    mut client: rt::TcpStream,
    backends: Rc<Vec<SocketAddr>>,
    answers: Rc<HashMap<u32, Answer>>,
    seen: Rc<RefCell<Seen>>,
) {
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
        let line = head.lines().next().unwrap().to_owned();
        seen.borrow_mut().connects.push(line.clone());
        let asked: u32 = line
            .strip_prefix("CONNECT slot-")
            .and_then(|t| t.split(':').next())
            .and_then(|k| k.parse().ok())
            .expect("a steering request");
        let served = match answers.get(&asked).copied().unwrap_or(Answer::Accept) {
            Answer::Accept => asked,
            Answer::ServeOn(slot) => slot,
            Answer::Refuse => {
                let refused = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
                let _ = client.write_all(refused).await;
                let _ = client.flush().await;
                return;
            }
            Answer::NoContent => {
                let _ = client.write_all(b"HTTP/1.1 204 No Content\r\n\r\n").await;
                let _ = client.flush().await;
                return;
            }
        };
        let ok = format!("HTTP/1.1 200 OK\r\nX-Slot-Id: {served}\r\n\r\n");
        if client.write_all(ok.as_bytes()).await.is_err() {
            return;
        }
        (Some(served), rest)
    } else {
        (None, head)
    };
    let Ok(mut server) = rt::TcpStream::connect(backends[slot.unwrap_or(0) as usize]).await else {
        return;
    };
    if server.write_all(&rest).await.is_err() {
        return;
    }
    let mut client = Watched {
        io: client,
        counted: Some(Counted::new(seen, slot)),
    };
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

pub(crate) fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match shard(metadata) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Here,
    }
}

pub(crate) fn plain() -> Server {
    Server::builder()
}

/// A slot-aware channel to `front`, keeping up to `connections` per
/// address (and per slot it steers to).
pub(crate) fn channel(front: &Front, connections: usize) -> SlotAwareChannel {
    let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
        .unwrap()
        .max_connections_per_address(connections);
    SlotAwareChannel::new(endpoint).route_by(by_shard)
}

/// What a call answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Answered {
    pub(crate) slot: u32,
    /// The owner slot the reply named.
    pub(crate) hint: Option<u32>,
    /// The port the call came from at its backend: its connection.
    pub(crate) conn: i64,
}

/// Calls for `key`, waiting `wait` ms at the server.
pub(crate) async fn call(
    c: &Client<SlotAwareChannel>,
    key: u64,
    wait: i64,
) -> Result<Answered, Status> {
    let mut req = Request::new(Msg {
        value: wait,
        slot: 0,
    });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    let reply = c.unary(req, "/test.Steer/Call", Codec::default()).await?;
    let hint = reply
        .metadata()
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    let reply = reply.into_inner();
    Ok(Answered {
        slot: reply.slot,
        hint,
        conn: reply.value,
    })
}

/// Calls for `key` until one comes on a connection steered to its owner,
/// which answers without a hint.
pub(crate) async fn until_steered(c: &Client<SlotAwareChannel>, key: u64) -> Answered {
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
