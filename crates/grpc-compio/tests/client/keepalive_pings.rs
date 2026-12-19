//! HTTP/2 keep-alive PINGs end to end: the client's and the server's
//! intervals and timeouts, a peer that stops answering, and a server's
//! GOAWAY for too many pings (gRFC A8). A proxy between client and server
//! records every PING frame and can stop forwarding one direction of a
//! connection, so a peer goes quiet without a partition. Runs on compio and
//! under the deterministic runtime.

use std::cell::RefCell;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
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
        match call.method() {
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
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let log = Proxy::default();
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
    (addr, log)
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
fn assert_spaced(pings: &[Instant], count: usize, interval: Duration) {
    assert!(pings.len() >= count, "{} pings, want {count}+", pings.len());
    for pair in pings.windows(2) {
        let gap = pair[1] - pair[0];
        assert!(
            gap >= interval.mul_f64(0.9),
            "PINGs {gap:?} apart, want about {interval:?}"
        );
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
        // Pings every 100 ms with no call open: far more than an enforcing
        // server allows (gRFC A8), so this one says it doesn't enforce.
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
        assert_spaced(&log.pings(0, Dir::ToServer), 4, Duration::from_millis(100));
        // The server answers them: the connection lives on.
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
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
        rt::sleep(Duration::from_millis(650)).await;
        assert_spaced(&log.pings(0, Dir::ToClient), 4, Duration::from_millis(100));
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
        assert!(!log.pings(0, Dir::ToServer).is_empty());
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
        assert!(!log.pings(0, Dir::ToClient).is_empty());
        assert_eq!(echo(&c, 2).await.unwrap(), 2);
        c.inner().close();
        server.shutdown().await;
    });
}

/// An h2 server that answers each call with its request message and OK,
/// except that on its first connection it holds calls after the first and
/// sends GOAWAY with ENHANCE_YOUR_CALM after `calm_after`.
async fn calming_server(calm_after: Duration) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        let mut first = true;
        while let Ok((io, _)) = listener.accept().await {
            let calming = std::mem::take(&mut first);
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                let deadline = rt::now() + calm_after;
                let mut answered = 0;
                let mut held = Vec::new();
                let mut timer = Box::pin(rt::sleep_until(deadline));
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
        let server = calming_server(Duration::from_millis(350)).await;
        let (addr, log) = proxy(server).await;
        let c = client(
            endpoint(addr)
                .http2_keep_alive_interval(Duration::from_millis(100))
                .keep_alive_timeout(Duration::from_secs(1))
                .keep_alive_while_idle(true),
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
        let second = log.pings(latest, Dir::ToServer);
        assert_spaced(&second, 3, Duration::from_millis(200));
        c.inner().close();
    });
}
