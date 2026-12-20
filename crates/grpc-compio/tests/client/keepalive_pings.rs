//! HTTP/2 keep-alive PINGs end to end: the client's and the server's
//! intervals and timeouts, a peer that stops answering, and a server's
//! GOAWAY for too many pings (gRFC A8). A proxy between client and server
//! records every PING frame and can stop forwarding one direction of a
//! connection, so a peer goes quiet without a partition. Runs on compio and
//! on compio-sim.

use std::cell::RefCell;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::common::start;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            // Sleeps for `value` milliseconds, then echoes.
            "/test.Svc/Sleep" => {
                grpc.unary(call, |req| async move {
                    let n = req.into_inner();
                    rt::sleep(Duration::from_millis(n.value as u64)).await;
                    Ok(Response::new(n))
                })
                .await
            }
            _ => Status::unimplemented(""),
        }
    }
}

/// Which way bytes go through the proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Dir {
    ToServer,
    ToClient,
}

/// What the proxy saw, and which directions it stopped forwarding.
#[derive(Default)]
struct Log {
    connections: usize,
    /// PING frames (not acks): connection, direction, when.
    pings: Vec<(usize, Dir, Instant)>,
    quiet: HashSet<(usize, Dir)>,
}

#[derive(Clone, Default)]
struct Proxy(Rc<RefCell<Log>>);

impl Proxy {
    /// The PINGs sent `dir` on connection `conn`, in order.
    fn pings(&self, conn: usize, dir: Dir) -> Vec<Instant> {
        let log = self.0.borrow();
        log.pings
            .iter()
            .filter(|(c, d, _)| *c == conn && *d == dir)
            .map(|(_, _, at)| *at)
            .collect()
    }

    fn connections(&self) -> usize {
        self.0.borrow().connections
    }

    /// Stops forwarding `dir` on connection `conn`: the receiving peer hears
    /// nothing more (the bytes are read and dropped).
    fn silence(&self, conn: usize, dir: Dir) {
        self.0.borrow_mut().quiet.insert((conn, dir));
    }
}

/// Finds HTTP/2 frame headers in one direction's bytes.
struct Frames {
    /// Bytes of the client preface still to skip.
    preface: usize,
    buf: Vec<u8>,
}

impl Frames {
    fn new(dir: Dir) -> Self {
        Frames {
            preface: if dir == Dir::ToServer { 24 } else { 0 },
            buf: Vec::new(),
        }
    }

    /// The (type, flags) of each frame completed by `bytes`.
    fn feed(&mut self, mut bytes: &[u8]) -> Vec<(u8, u8)> {
        let skip = self.preface.min(bytes.len());
        self.preface -= skip;
        bytes = &bytes[skip..];
        self.buf.extend_from_slice(bytes);
        let mut frames = Vec::new();
        while self.buf.len() >= 9 {
            let len = usize::from(self.buf[0]) << 16
                | usize::from(self.buf[1]) << 8
                | usize::from(self.buf[2]);
            if self.buf.len() < 9 + len {
                break;
            }
            frames.push((self.buf[3], self.buf[4]));
            self.buf.drain(..9 + len);
        }
        frames
    }
}

const PING: u8 = 0x6;
const ACK: u8 = 0x1;

/// Starts a proxy to `upstream`; returns its address and its log.
async fn proxy(upstream: SocketAddr) -> (SocketAddr, Proxy) {
    let log = Proxy::default();
    (proxy_into(upstream, log.clone()).await, log)
}

/// Starts a proxy to `upstream` that records into `log`; returns its
/// address.
async fn proxy_into(upstream: SocketAddr, log: Proxy) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let shared = log.clone();
    rt::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let conn = {
                let mut log = shared.0.borrow_mut();
                log.connections += 1;
                log.connections - 1
            };
            let Ok(server) = rt::TcpStream::connect(upstream).await else {
                continue;
            };
            let (client_r, client_w) = tokio::io::split(client);
            let (server_r, server_w) = tokio::io::split(server);
            rt::spawn(pump(
                conn,
                Dir::ToServer,
                client_r,
                server_w,
                shared.clone(),
            ))
            .detach();
            rt::spawn(pump(
                conn,
                Dir::ToClient,
                server_r,
                client_w,
                shared.clone(),
            ))
            .detach();
        }
    })
    .detach();
    addr
}

async fn pump(
    conn: usize,
    dir: Dir,
    mut from: impl tokio::io::AsyncRead + Unpin,
    mut to: impl tokio::io::AsyncWrite + Unpin,
    log: Proxy,
) {
    let mut frames = Frames::new(dir);
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = match from.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let now = rt::now();
        for (kind, flags) in frames.feed(&buf[..n]) {
            if kind == PING && flags & ACK == 0 {
                log.0.borrow_mut().pings.push((conn, dir, now));
            }
        }
        if log.0.borrow().quiet.contains(&(conn, dir)) {
            continue;
        }
        // compio's streams buffer writes: flush each piece.
        if to.write_all(&buf[..n]).await.is_err() || to.flush().await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}

/// Asserts each gap between `pings` is about `interval` (at least 90% of
/// it), and that there are at least `count`.
/// Checks that `pings` holds at least `count` PINGs about `interval`
/// apart. A late timer or a late read by the proxy shifts one PING's time
/// both ways, so each gap only has to be over half the interval, and the
/// gaps together about the interval each.
fn assert_spaced(pings: &[Instant], count: usize, interval: Duration) {
    assert!(pings.len() >= count, "{} pings, want {count}+", pings.len());
    for pair in pings.windows(2) {
        let gap = pair[1] - pair[0];
        assert!(
            gap >= interval / 2,
            "PINGs {gap:?} apart, want about {interval:?}"
        );
    }
    let (first, last) = (pings[0], pings[pings.len() - 1]);
    let gaps = u32::try_from(pings.len() - 1).expect("a few PINGs");
    assert!(
        last - first >= (interval * gaps).mul_f64(0.9),
        "{} PINGs over {:?}, want about {interval:?} apart",
        pings.len(),
        last - first
    );
}

/// Waits until the proxy has seen `count` PINGs sent `dir` on connection
/// `conn`, for at most 10 s, and gives back those it saw. A fixed sleep
/// fails under load, when timers fire late.
async fn wait_pings(log: &Proxy, conn: usize, dir: Dir, count: usize) -> Vec<Instant> {
    let give_up = rt::now() + Duration::from_secs(10);
    loop {
        let pings = log.pings(conn, dir);
        if pings.len() >= count || rt::now() >= give_up {
            return pings;
        }
        rt::sleep(Duration::from_millis(20)).await;
    }
}

fn client(endpoint: Endpoint) -> Client<Channel> {
    Client::new(endpoint.connect_lazy())
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

async fn echo(c: &Client<Channel>, value: i64) -> Result<i64, Status> {
    let reply = c
        .unary(
            Request::new(Num { value }),
            "/test.Svc/Echo",
            Codec::default(),
        )
        .await?;
    Ok(reply.into_inner().value)
}

async fn sleep_call(c: &Client<Channel>, millis: i64) -> Result<i64, Status> {
    let reply = c
        .unary(
            Request::new(Num { value: millis }),
            "/test.Svc/Sleep",
            Codec::default(),
        )
        .await?;
    Ok(reply.into_inner().value)
}

#[test]
fn client_pings_at_its_interval() {
    rt::test(|| async {
        // Pings every 100 ms with no call open: far more than a server
        // allows by default (gRFC A8), so this one lets the client.
        let server = start(Svc, Server::builder().http2_keepalive_min_time(None)).await;
        let (addr, log) = proxy(server.addr).await;
        let c = client(
            endpoint(addr)
                .http2_keep_alive_interval(Duration::from_millis(100))
                .keep_alive_timeout(Duration::from_secs(1))
                .keep_alive_while_idle(true)
                .http2_max_pings_without_data(None),
        );
        assert_eq!(echo(&c, 1).await.unwrap(), 1);
        let pings = wait_pings(&log, 0, Dir::ToServer, 4).await;
        assert_spaced(&pings, 4, Duration::from_millis(100));
        // The server answers them: the connection lives on.
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
        assert_eq!(log.connections(), 1);
        c.inner().close();
        server.shutdown().await;
    });
}

/// gRPC C++'s default: two PINGs with nothing sent in between, then none
/// until a call sends something.
#[test]
fn client_stops_pinging_after_two_pings_without_data() {
    rt::test(|| async {
        let server = start(Svc, Server::builder().http2_keepalive_min_time(None)).await;
        let (addr, log) = proxy(server.addr).await;
        let c = client(
            endpoint(addr)
                .http2_keep_alive_interval(Duration::from_millis(100))
                .keep_alive_timeout(Duration::from_secs(1))
                .keep_alive_while_idle(true),
        );
        assert_eq!(echo(&c, 1).await.unwrap(), 1);
        rt::sleep(Duration::from_millis(650)).await;
        assert_eq!(log.pings(0, Dir::ToServer).len(), 2);
        // A call sends data: two more.
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
        rt::sleep(Duration::from_millis(650)).await;
        assert_eq!(log.pings(0, Dir::ToServer).len(), 4);
        assert_eq!(log.connections(), 1);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_pings_at_its_interval() {
    rt::test(|| async {
        let server = start(
            Svc,
            Server::builder()
                .http2_keepalive_interval(Duration::from_millis(100))
                .http2_keepalive_timeout(Duration::from_secs(1)),
        )
        .await;
        let (addr, log) = proxy(server.addr).await;
        let c = client(endpoint(addr));
        assert_eq!(echo(&c, 1).await.unwrap(), 1);
        let pings = wait_pings(&log, 0, Dir::ToClient, 4).await;
        assert_spaced(&pings, 4, Duration::from_millis(100));
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
        assert_eq!(log.connections(), 1);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_closes_when_the_server_stops_answering() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, log) = proxy(server.addr).await;
        let c = client(
            endpoint(addr)
                .http2_keep_alive_interval(Duration::from_millis(100))
                .keep_alive_timeout(Duration::from_millis(200)),
        );
        assert_eq!(echo(&c, 1).await.unwrap(), 1);
        // The server goes quiet: no response, no PING ack.
        log.silence(0, Dir::ToClient);
        let begun = rt::now();
        let err = sleep_call(&c, 60_000).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(rt::now() - begun < Duration::from_secs(2));
        // The PING was sent; the proxy may log it after the call fails.
        assert!(!wait_pings(&log, 0, Dir::ToServer, 1).await.is_empty());
        // The next call goes on a new connection.
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
        assert_eq!(log.connections(), 2);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_closes_when_the_client_stops_answering() {
    rt::test(|| async {
        let server = start(
            Svc,
            Server::builder()
                .http2_keepalive_interval(Duration::from_millis(100))
                .http2_keepalive_timeout(Duration::from_millis(200)),
        )
        .await;
        let (addr, log) = proxy(server.addr).await;
        let c = client(endpoint(addr));
        assert_eq!(echo(&c, 1).await.unwrap(), 1);
        // The client goes quiet: its PING acks (and this call) never arrive.
        log.silence(0, Dir::ToServer);
        let begun = rt::now();
        let err = sleep_call(&c, 60_000).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(rt::now() - begun < Duration::from_secs(2));
        // The PING was sent; the proxy may log it after the call fails.
        assert!(!wait_pings(&log, 0, Dir::ToClient, 1).await.is_empty());
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
        c.inner().close();
        server.shutdown().await;
    });
}

/// An h2 server that answers each call with its request message and OK,
/// except that on its first connection it holds calls after the first and
/// sends GOAWAY with ENHANCE_YOUR_CALM after `calm_after`, once `ready`
/// says so (it waits at most 10 s more for that).
async fn calming_server(calm_after: Duration, ready: impl Fn() -> bool + 'static) -> SocketAddr {
    let ready = Rc::new(ready);
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        let mut first = true;
        while let Ok((io, _)) = listener.accept().await {
            let calming = std::mem::take(&mut first);
            let ready = ready.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                let deadline = rt::now() + calm_after;
                let mut answered = 0;
                let mut held = Vec::new();
                let mut timer = Box::pin(async move {
                    rt::sleep_until(deadline).await;
                    let give_up = rt::now() + Duration::from_secs(10);
                    while !ready() && rt::now() < give_up {
                        rt::sleep(Duration::from_millis(20)).await;
                    }
                });
                let mut calmed = false;
                loop {
                    let accepted = std::future::poll_fn(|cx| {
                        use std::future::Future;
                        if calming && !calmed && timer.as_mut().poll(cx).is_ready() {
                            return std::task::Poll::Ready(None);
                        }
                        conn.poll_accept(cx).map(Some)
                    })
                    .await;
                    match accepted {
                        None => {
                            calmed = true;
                            conn.abrupt_shutdown(h2::Reason::ENHANCE_YOUR_CALM);
                        }
                        Some(Some(Ok((request, respond)))) => {
                            if calming && answered > 0 {
                                held.push(respond);
                                continue;
                            }
                            answered += 1;
                            rt::spawn(answer(request, respond)).detach();
                        }
                        Some(_) => break,
                    }
                }
                drop(held);
            })
            .detach();
        }
    })
    .detach();
    addr
}

async fn answer(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
) {
    let mut body = request.into_body();
    let mut data = Vec::new();
    while let Some(Ok(chunk)) = body.data().await {
        let _ = body.flow_control().release_capacity(chunk.len());
        data.extend_from_slice(&chunk);
    }
    let response = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let Ok(mut send) = respond.send_response(response, false) else {
        return;
    };
    let _ = send.send_data(Bytes::from(data), false);
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    let _ = send.send_trailers(trailers);
}

/// gRFC A8: a GOAWAY with ENHANCE_YOUR_CALM fails the calls on the
/// connection with UNAVAILABLE, and the client doubles its keep-alive
/// interval for the connections after it.
#[test]
fn too_many_pings_fails_calls_unavailable_and_doubles_the_interval() {
    rt::test(|| async {
        // The GOAWAY waits for the PINGs the first connection is checked
        // for: under load the first one can come late.
        let log = Proxy::default();
        let pinged = log.clone();
        let server = calming_server(Duration::from_millis(350), move || {
            pinged.pings(0, Dir::ToServer).len() >= 2
        })
        .await;
        let addr = proxy_into(server, log.clone()).await;
        let c = client(
            endpoint(addr)
                .http2_keep_alive_interval(Duration::from_millis(100))
                .keep_alive_timeout(Duration::from_secs(1))
                .keep_alive_while_idle(true)
                .http2_max_pings_without_data(None),
        );
        assert_eq!(echo(&c, 1).await.unwrap(), 1);
        // Held until the GOAWAY takes the connection down.
        let err = echo(&c, 2).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        let first = log.pings(0, Dir::ToServer);
        assert_spaced(&first, 2, Duration::from_millis(100));
        // The connection the channel uses next pings half as often. (Which
        // one that is depends on the runtime: the channel may make a new
        // subchannel, and the old one may have dialed again first.)
        assert_eq!(echo(&c, 3).await.unwrap(), 3);
        rt::sleep(Duration::from_millis(900)).await;
        let latest = log.connections() - 1;
        assert!(latest >= 1, "a new connection after the GOAWAY");
        let second = wait_pings(&log, latest, Dir::ToServer, 3).await;
        assert_spaced(&second, 3, Duration::from_millis(200));
        c.inner().close();
    });
}
