//! `CoreAwareChannel` steering: once a hint names a call's owner core K,
//! the channel opens a connection with `CONNECT core-K` and sends K's calls
//! there (see the core-routing wire spec).
//!
//! The server here is a small steering front written in this file: it reads
//! a connection's first bytes, answers `CONNECT core-K` as the test asks
//! (accept, refuse, or name another core in `X-Core-Id`), and pipes the
//! connection to the backend that plays core K. A connection that doesn't
//! start with `CONNECT` goes to core 0, as the ordinary connection. Each
//! backend owns the key equal to its core number, and names the owner in
//! `compio-owner-core` when a call for another core's key reaches it, as a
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

use grpc_compio::client::{CoreAwareChannel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{CallCredentials, RequestInfo};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{CoreId, Route, RouteKey};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status, rt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Msg {
    /// The request: how long to wait, in ms. The reply: the port the call
    /// came from, which names its connection.
    #[prost(int64, tag = "1")]
    value: i64,
    /// The reply: the core that answered.
    #[prost(uint32, tag = "2")]
    core: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// One backend: plays server core `core`, and owns key `core`.
struct Backend {
    core: u32,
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
        let core = self.core;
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
                    core,
                });
                *reply.metadata_mut() = echoed;
                if let Some(owner) = owner.filter(|&owner| owner != u64::from(core)) {
                    reply
                        .metadata_mut()
                        .insert("compio-owner-core", owner.to_string().parse().unwrap());
                }
                Ok(reply)
            })
            .await
    }
}

/// How the front answers `CONNECT core-K` for one K.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    /// Serves it on core K (the default).
    Accept,
    /// `400` and close.
    Refuse,
    /// Serves it on this core, and says so in `X-Core-Id`.
    ServeOn(u32),
}

/// What the front saw.
#[derive(Default)]
pub(crate) struct Seen {
    /// The CONNECT request lines, in order.
    pub(crate) connects: Vec<String>,
    /// Open connections steered to each core.
    pub(crate) open: HashMap<u32, usize>,
    /// The most steered connections each core had open at once.
    pub(crate) peak: HashMap<u32, usize>,
    /// Open ordinary connections.
    pub(crate) ordinary: usize,
}

/// The steering front, and the backends behind it.
pub(crate) struct Front {
    pub(crate) addr: SocketAddr,
    pub(crate) seen: Rc<RefCell<Seen>>,
    pub(crate) backends: Vec<common::Running>,
    _accepting: rt::JoinHandle<()>,
}

impl Front {
    /// A front over `cores` backends, each built with `server`, answering
    /// CONNECT as `answers` says (accepting the cores it doesn't name).
    pub(crate) async fn start(
        cores: u32,
        server: fn() -> Server,
        answers: &[(u32, Answer)],
    ) -> Front {
        let mut backends = Vec::new();
        for core in 0..cores {
            backends.push(common::start(Backend { core }, server()).await);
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
            _accepting: accepting,
        }
    }

    /// The cores the CONNECTs it got asked for, in order.
    pub(crate) fn connects(&self) -> Vec<u32> {
        self.seen
            .borrow()
            .connects
            .iter()
            .map(|line| {
                let target = line.split(' ').nth(1).unwrap();
                let core = target.strip_prefix("core-").unwrap();
                core.split(':').next().unwrap().parse().unwrap()
            })
            .collect()
    }

    pub(crate) fn open(&self, core: u32) -> usize {
        self.seen.borrow().open.get(&core).copied().unwrap_or(0)
    }

    pub(crate) fn peak(&self, core: u32) -> usize {
        self.seen.borrow().peak.get(&core).copied().unwrap_or(0)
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
    /// The core it was steered to; `None` for an ordinary connection.
    core: Option<u32>,
}

impl Counted {
    fn new(seen: Rc<RefCell<Seen>>, core: Option<u32>) -> Counted {
        {
            let mut s = seen.borrow_mut();
            match core {
                Some(core) => {
                    let open = s.open.entry(core).or_default();
                    *open += 1;
                    let open = *open;
                    let peak = s.peak.entry(core).or_default();
                    *peak = (*peak).max(open);
                }
                None => s.ordinary += 1,
            }
        }
        Counted { seen, core }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        let mut s = self.seen.borrow_mut();
        match self.core {
            Some(core) => *s.open.get_mut(&core).unwrap() -= 1,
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
    let (core, rest) = if head.starts_with(b"CONNECT ") {
        let end = head.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let rest = head.split_off(end);
        let head = String::from_utf8(head).unwrap();
        let line = head.lines().next().unwrap().to_owned();
        seen.borrow_mut().connects.push(line.clone());
        let asked: u32 = line
            .strip_prefix("CONNECT core-")
            .and_then(|t| t.split(':').next())
            .and_then(|k| k.parse().ok())
            .expect("a steering request");
        let served = match answers.get(&asked).copied().unwrap_or(Answer::Accept) {
            Answer::Accept => asked,
            Answer::ServeOn(core) => core,
            Answer::Refuse => {
                let refused = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
                let _ = client.write_all(refused).await;
                let _ = client.flush().await;
                return;
            }
        };
        let ok = format!("HTTP/1.1 200 OK\r\nX-Core-Id: {served}\r\n\r\n");
        if client.write_all(ok.as_bytes()).await.is_err() {
            return;
        }
        (Some(served), rest)
    } else {
        (None, head)
    };
    let Ok(mut server) = rt::TcpStream::connect(backends[core.unwrap_or(0) as usize]).await else {
        return;
    };
    if server.write_all(&rest).await.is_err() {
        return;
    }
    let mut client = Watched {
        io: client,
        counted: Some(Counted::new(seen, core)),
    };
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

pub(crate) fn by_shard(_path: &str, metadata: &MetadataMap) -> Route {
    match shard(metadata) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Here,
    }
}

pub(crate) fn plain() -> Server {
    Server::builder()
}

/// A core-aware channel to `front`, keeping up to `connections` per
/// address (and per core it steers to).
pub(crate) fn channel(front: &Front, connections: usize) -> CoreAwareChannel {
    let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
        .unwrap()
        .max_connections_per_address(connections);
    CoreAwareChannel::new(endpoint).route_by(by_shard)
}

/// What a call answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Answered {
    pub(crate) core: u32,
    /// The owner core the reply named.
    pub(crate) hint: Option<u32>,
    /// The port the call came from at its backend: its connection.
    pub(crate) conn: i64,
}

/// Calls for `key`, waiting `wait` ms at the server.
pub(crate) async fn call(
    c: &Client<CoreAwareChannel>,
    key: u64,
    wait: i64,
) -> Result<Answered, Status> {
    let mut req = Request::new(Msg {
        value: wait,
        core: 0,
    });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    let reply = c.unary(req, "/test.Steer/Call", Codec::default()).await?;
    let hint = reply
        .metadata()
        .get("compio-owner-core")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    let reply = reply.into_inner();
    Ok(Answered {
        core: reply.core,
        hint,
        conn: reply.value,
    })
}

/// Calls for `key` until one comes on a connection steered to its owner,
/// which answers without a hint.
pub(crate) async fn until_steered(c: &Client<CoreAwareChannel>, key: u64) -> Answered {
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

#[test]
fn calls_move_to_a_steered_connection_after_the_first_hint() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        // The first call takes the ordinary connection, to core 0, and
        // learns that core 2 owns the key.
        let first = call(&c, 2, 0).await.unwrap();
        assert_eq!((first.core, first.hint), (0, Some(2)));
        assert_eq!(channel.cached_core(RouteKey::from(2)), Some(CoreId::new(2)));
        // Soon its calls go on a connection steered to core 2.
        let steered = until_steered(&c, 2).await;
        assert_eq!(steered.core, 2);
        for _ in 0..5 {
            assert_eq!(call(&c, 2, 0).await.unwrap(), steered);
        }
        assert_eq!(front.connects(), [2], "one CONNECT, to core 2");
        assert_eq!(
            (front.open(2), front.peak(2)),
            (1, 1),
            "one steered connection"
        );
        let line = front.seen.borrow().connects[0].clone();
        let port = front.addr.port();
        assert_eq!(line, format!("CONNECT core-2:{port} HTTP/1.1"));
        // A call without a key, and one for a key not yet learned, still
        // take the ordinary connection.
        let other = call(&c, 1, 0).await.unwrap();
        assert_eq!(
            (other.core, other.hint, other.conn),
            (0, Some(1), first.conn)
        );
        assert_eq!(front.seen.borrow().ordinary, 1);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn a_reply_naming_another_core_stops_steering_to_it() {
    rt::test(|| async {
        // Core 5 is past the server's cores: it serves the steered
        // connection on core 0, and says so.
        let front = Front::start(1, plain, &[(5, Answer::ServeOn(0))]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        let ordinary = call(&c, 5, 0).await.unwrap();
        assert_eq!(ordinary.hint, Some(5));
        rt::timeout(Duration::from_secs(5), async {
            while front.connects().is_empty() {
                call(&c, 5, 0).await.unwrap();
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a steered dial to core 5");
        // Calls for core 5 stay on the ordinary connection, and the
        // channel doesn't dial core 5 again and again.
        for _ in 0..30 {
            let answered = call(&c, 5, 0).await.unwrap();
            assert_eq!(answered.conn, ordinary.conn, "the ordinary connection");
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(front.connects(), [5]);
        channel.shutdown();
        front.stop().await;
    });
}

#[test]
fn a_failed_steered_connection_falls_back_to_the_ordinary_connection() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[(1, Answer::Refuse)]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        let first = call(&c, 1, 0).await.unwrap();
        for _ in 0..30 {
            let started = rt::now();
            let answered = call(&c, 1, 0).await.unwrap();
            assert!(rt::now() - started < Duration::from_secs(1), "never waits");
            assert_eq!(answered.conn, first.conn, "the ordinary connection");
            rt::sleep(Duration::from_millis(10)).await;
        }
        // Core 1 is backed off: a refused dial isn't retried at once.
        let connects = front.connects();
        assert!(
            !connects.is_empty() && connects.len() <= 2 && connects.iter().all(|&k| k == 1),
            "{connects:?}"
        );
        // Other cores are steered as usual.
        call(&c, 2, 0).await.unwrap();
        let steered = until_steered(&c, 2).await;
        assert_eq!(steered.core, 2);
        assert_ne!(steered.conn, first.conn);
        channel.shutdown();
        front.stop().await;
    });
}

/// Names the core that answered, on a routing per-core server.
struct Owner {
    core: u32,
}

impl NamedService for Owner {
    const NAME: &'static str = "test.Steer";
}

impl Service for Owner {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                let port = req.remote_addr().map_or(0, |addr| addr.port());
                Ok(Response::new(Msg {
                    value: i64::from(port),
                    core,
                }))
            })
            .await
    }
}

/// Against grpc-compio's own steering server: `serve_per_core` with
/// `route_by`, all cores on one port.
#[test]
fn a_routing_per_core_server_serves_steered_calls_on_their_owner() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::routing::Core;
    use grpc_compio::server::serve_per_core;

    let n = 3u32;
    rt::test(|| {
        common::with_cores(n as usize, async move {
            let server =
                serve_per_core(n as usize, "127.0.0.1:0".parse().unwrap(), |core: Core| {
                    Server::builder()
                        .core(&core)
                        .route_by(HashPlacement::new(core.count()), shard_router)
                        .add_service(Owner {
                            core: core.id().get(),
                        })
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n);
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let channel = CoreAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            for owner in 0..n {
                let key = placement.key_on(owner);
                // The ordinary connection lands on whichever core the
                // kernel picks: the call hops there unless that is its
                // owner, and the answer names the owner either way.
                let first = call(&c, key, 0).await.unwrap();
                assert_eq!(first.core, owner);
                assert_eq!(first.hint, Some(owner));
                // Then its calls come on a connection steered to the owner.
                let steered = until_steered(&c, key).await;
                assert_eq!(steered.core, owner);
                assert_ne!(steered.conn, first.conn, "a connection of its own");
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn a_wait_for_ready_call_waits_on_the_ordinary_connection_while_its_core_is_not_steered() {
    use std::cell::Cell;

    use grpc_compio::client::service_config::ServiceConfig;

    rt::test(|| async {
        // Core 1's steered connection never comes up.
        let mut front = Front::start(2, plain, &[(1, Answer::Refuse)]).await;
        let config = r#"{"methodConfig": [
                {"name": [{"service": "test.Steer"}], "waitForReady": true}
            ]}"#
        .parse::<ServiceConfig>()
        .unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .service_config(config);
        let channel = CoreAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        // The channel learns that core 1 owns key 1.
        assert_eq!(call(&c, 1, 0).await.unwrap().hint, Some(1));
        // Core 0, behind the ordinary connection, goes away: nothing is
        // ready for key 1.
        let backend = front.backends.remove(0);
        let addr = backend.addr;
        backend.shutdown().await;
        let done = Rc::new(Cell::new(false));
        let finished = done.clone();
        let waiting = rt::spawn(async move {
            let answered = call(&c, 1, 0).await;
            finished.set(true);
            answered
        });
        rt::sleep(Duration::from_millis(500)).await;
        assert!(!done.get(), "the call waits for ready, never failing fast");
        // Core 0 comes back on its address, and the call goes through.
        let listener = common::rebind(addr).await;
        let stop = common::Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(Backend { core: 0 });
        let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
        let answered = rt::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the call ends once core 0 is back")
            .unwrap()
            .unwrap();
        assert_eq!((answered.core, answered.hint), (0, Some(1)));
        channel.shutdown();
        front.backends.insert(
            0,
            common::Running {
                addr,
                stop,
                serving,
            },
        );
        front.stop().await;
    });
}

/// Over HTTP/3, against `serve_per_core_http3` with `route_by`: the steered
/// connection's first Initial names the owner core, which the server's
/// reuseport program routes it to.
///
/// Linux only: the reuseport program is classic BPF on Linux. Elsewhere the
/// server can't route datagrams by connection ID, so a steered connection
/// lands on a hashed core and its calls hop (the documented fallback), and
/// this test's "calls move to a steered connection" never holds.
#[cfg(all(feature = "tls", feature = "http3", target_os = "linux"))]
#[test]
fn http3_calls_are_steered_to_their_owner_core() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::server::serve_per_core_http3;

    let n = 3u32;
    rt::test(|| {
        common::with_cores(n as usize, async move {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = crate::certs::Pki::new();
            let tls = pki.server();
            let server =
                serve_per_core_http3(n as usize, "127.0.0.1:0".parse().unwrap(), move |core| {
                    Server::builder()
                        .tls_config(tls.clone())
                        .unwrap()
                        .core(&core)
                        .route_by(HashPlacement::new(core.count()), shard_router)
                        .add_service(Owner {
                            core: core.id().get(),
                        })
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n);
            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .http3(true)
                .tls_config(pki.client())
                .unwrap();
            let channel = CoreAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            for owner in 0..n {
                let key = placement.key_on(owner);
                let first = call(&c, key, 0).await.unwrap();
                assert_eq!((first.core, first.hint), (owner, Some(owner)));
                let steered = until_steered(&c, key).await;
                assert_eq!(steered.core, owner);
                for _ in 0..5 {
                    let again = call(&c, key, 0).await.unwrap();
                    assert_eq!((again.core, again.hint), (owner, None), "stays steered");
                }
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

/// A request extension that counts its copies.
#[derive(Debug)]
struct Copies(Arc<AtomicUsize>);

impl Clone for Copies {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::Relaxed);
        Copies(self.0.clone())
    }
}

/// Calls for `key`, if any, with `metadata` and a [`Copies`] counting into
/// `copies`; answers with the metadata the reply echoed.
async fn call_with(
    c: &Client<CoreAwareChannel>,
    key: Option<u64>,
    metadata: &[(&'static str, &'static str)],
    copies: &Arc<AtomicUsize>,
) -> Result<(Answered, MetadataMap), Status> {
    let mut req = Request::new(Msg { value: 0, core: 0 });
    if let Some(key) = key {
        req.metadata_mut()
            .insert("shard-id", key.to_string().parse().unwrap());
    }
    for &(name, value) in metadata {
        req.metadata_mut().append(name, value.parse().unwrap());
    }
    req.extensions_mut().insert(Copies(copies.clone()));
    let reply = c.unary(req, "/test.Steer/Call", Codec::default()).await?;
    let echoed = reply.metadata().clone();
    let hint = echoed
        .get("compio-owner-core")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    let reply = reply.into_inner();
    let answered = Answered {
        core: reply.core,
        hint,
        conn: reply.value,
    };
    Ok((answered, echoed))
}

/// The channel keeps no copy of a steered call's request for its fallback:
/// neither a steered call nor an ordinary one copies its extensions.
#[test]
fn a_steered_call_never_copies_its_request() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let channel = channel(&front, 1);
        let c = Client::new(channel.clone());
        call(&c, 2, 0).await.unwrap();
        until_steered(&c, 2).await;
        let steered = Arc::new(AtomicUsize::new(0));
        for _ in 0..10 {
            let (answered, _) = call_with(&c, Some(2), &[], &steered).await.unwrap();
            assert_eq!((answered.core, answered.hint), (2, None), "steered");
        }
        let ordinary = Arc::new(AtomicUsize::new(0));
        for _ in 0..10 {
            let (answered, _) = call_with(&c, None, &[], &ordinary).await.unwrap();
            assert_eq!(answered.core, 0, "the ordinary connection");
        }
        assert_eq!(
            steered.load(Ordering::Relaxed),
            0,
            "no copy for the fallback"
        );
        assert_eq!(
            ordinary.load(Ordering::Relaxed),
            0,
            "no copy on the ordinary path"
        );
        channel.shutdown();
        front.stop().await;
    });
}

/// Call credentials that fail with `Unavailable` the next `fail` times
/// they are asked.
#[derive(Clone)]
struct Flaky {
    fail: Arc<AtomicUsize>,
}

impl CallCredentials for Flaky {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        // One thread asks: a load then a decrement doesn't race.
        if self.fail.load(Ordering::Relaxed) > 0 {
            self.fail.fetch_sub(1, Ordering::Relaxed);
            return Err(Status::unavailable("the token server is down"));
        }
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", "Bearer t".parse().unwrap());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

#[test]
fn a_steered_call_that_fails_before_it_is_sent_falls_back_with_its_own_metadata() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let fail = Arc::new(AtomicUsize::new(0));
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .call_credentials(Flaky { fail: fail.clone() });
        let channel = CoreAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        call(&c, 2, 0).await.unwrap();
        let steered = until_steered(&c, 2).await;
        // The steered call's credentials fail, so nothing of it is sent:
        // the ordinary connection takes it, with the call's metadata as it
        // was and the credentials' once.
        fail.store(1, Ordering::Relaxed);
        let copies = Arc::new(AtomicUsize::new(0));
        let many = [("x-many", "one"), ("x-many", "two")];
        let (answered, echoed) = call_with(&c, Some(2), &many, &copies).await.unwrap();
        assert_eq!(fail.load(Ordering::Relaxed), 0, "the steered call failed");
        assert_eq!(
            (answered.core, answered.hint),
            (0, Some(2)),
            "on the ordinary connection"
        );
        let echoed_many: Vec<&str> = echoed
            .get_all("x-many")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(echoed_many, ["one", "two"]);
        assert_eq!(echoed.get_all("authorization").iter().count(), 1);
        // The next call is steered again.
        let (answered, _) = call_with(&c, Some(2), &[], &copies).await.unwrap();
        assert_eq!(
            (answered.core, answered.hint, answered.conn),
            (2, None, steered.conn)
        );
        channel.shutdown();
        front.stop().await;
    });
}

/// Call credentials that refuse (`Unauthenticated`) the next `refuse` times
/// they are asked.
#[derive(Clone)]
struct Refusing {
    refuse: Arc<AtomicUsize>,
}

impl CallCredentials for Refusing {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        if self.refuse.load(Ordering::Relaxed) > 0 {
            self.refuse.fetch_sub(1, Ordering::Relaxed);
            return Err(Status::unauthenticated("no token for this call"));
        }
        Ok(MetadataMap::new())
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

/// A steered call whose credentials fail with anything but `Unavailable`
/// fails with that status: no other connection would do better, so it
/// doesn't fall back (and its credentials aren't asked again).
#[test]
fn a_steered_call_whose_credentials_refuse_it_fails_without_falling_back() {
    rt::test(|| async {
        let front = Front::start(3, plain, &[]).await;
        let refuse = Arc::new(AtomicUsize::new(0));
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .call_credentials(Refusing {
                refuse: refuse.clone(),
            });
        let channel = CoreAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        call(&c, 2, 0).await.unwrap();
        let steered = until_steered(&c, 2).await;
        refuse.store(1, Ordering::Relaxed);
        let refused = call(&c, 2, 0).await.unwrap_err();
        assert_eq!(
            refused.code(),
            grpc_compio::Code::Unauthenticated,
            "{refused:?}"
        );
        assert_eq!(refuse.load(Ordering::Relaxed), 0, "asked once, no fallback");
        // The next call is steered again.
        let answered = call(&c, 2, 0).await.unwrap();
        assert_eq!(
            (answered.core, answered.hint, answered.conn),
            (2, None, steered.conn)
        );
        channel.shutdown();
        front.stop().await;
    });
}
