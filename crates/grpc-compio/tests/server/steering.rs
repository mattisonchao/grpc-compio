//! CONNECT steering: a connection that opens with `CONNECT core-K`, before
//! TLS and HTTP/2, is served on core K (see the core-routing wire spec).
//!
//! Each core of the test cluster listens on its own address, so a test
//! picks the accepting core by the address it dials, and steers from there.

use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use common::placements::HashPlacement;
use common::{framed_msg, request};
use grpc_compio::{Code, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::redirect::{Cluster, Msg, assert_from, msg, plain};

/// The reply to a refused CONNECT.
const REFUSED: &[u8] =
    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

/// Whether the server moves a steered socket to the core it names. The
/// compio-sim moves none yet: it answers with the accepting core, and the
/// connection's calls hop.
const MOVES_SOCKETS: bool = cfg!(not(compio_sim));

/// The core that serves a connection accepted on `accepting` and steered to
/// `k`, on a server with `n` cores.
fn serving(accepting: u32, k: u32, n: u32) -> u32 {
    if k < n && (MOVES_SOCKETS || k == accepting) {
        k
    } else {
        accepting
    }
}

fn accepted(core: u32) -> Vec<u8> {
    format!("HTTP/1.1 200 OK\r\nX-Core-Id: {core}\r\n\r\n").into_bytes()
}

/// Sends `head` on a new connection to `addr`, then reads the reply one
/// byte at a time up to the end of its head (or the connection's end), so
/// nothing after it is read: as the wire spec's Go dialer does.
async fn send_head(addr: SocketAddr, head: &[u8]) -> (rt::TcpStream, Vec<u8>) {
    let mut stream = rt::TcpStream::connect(addr).await.unwrap();
    stream.write_all(head).await.unwrap();
    stream.flush().await.unwrap();
    let mut reply = Vec::new();
    let mut byte = [0u8; 1];
    while !reply.ends_with(b"\r\n\r\n") && reply.len() <= 1024 {
        match stream.read(&mut byte).await {
            Ok(1) => reply.push(byte[0]),
            _ => break,
        }
    }
    (stream, reply)
}

/// `CONNECT core-<core>:<port>` on a new connection to `addr`, exactly as
/// the wire spec writes it.
async fn steer(addr: SocketAddr, core: u32) -> (rt::TcpStream, Vec<u8>) {
    let target = format!("core-{core}:{}", addr.port());
    let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
    send_head(addr, head.as_bytes()).await
}

/// HTTP/2 on a connection, its task running on its own.
async fn h2_on(stream: rt::TcpStream) -> h2::client::SendRequest<Bytes> {
    let (send, conn) = h2::client::handshake(stream).await.unwrap();
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    send
}

/// Calls `Where` for `key` on `send`: the answering `core/thread` and the
/// owner core the response names.
async fn where_is(send: &mut h2::client::SendRequest<Bytes>, key: u64) -> (String, Option<u32>) {
    let key = key.to_string();
    let answer = common::call(
        send,
        request("/test.Shard/Where", &[("shard-id", &key)]),
        framed_msg(&msg(0)),
    )
    .await;
    assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
    let hint = answer
        .headers
        .get("compio-owner-core")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    let text = answer.decoded::<Msg>().remove(0).text;
    (text, hint)
}

/// Reads until the server closes the connection; how long that took.
async fn closed_after(mut stream: rt::TcpStream) -> Duration {
    let started = rt::now();
    let mut buf = [0u8; 1024];
    rt::timeout(Duration::from_secs(30), async {
        while let Ok(n) = stream.read(&mut buf).await {
            if n == 0 {
                break;
            }
        }
    })
    .await
    .expect("the server closes the connection");
    rt::now() - started
}

#[test]
fn connect_core_k_is_served_on_core_k() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            for k in 0..n {
                let (stream, reply) = steer(cluster.addrs[accepting as usize], k).await;
                let serving = serving(accepting, k, n);
                assert_eq!(
                    reply,
                    accepted(serving),
                    "{}",
                    String::from_utf8_lossy(&reply)
                );
                let mut send = h2_on(stream).await;
                // Steered to its owner: runs there, with no hint. Served
                // elsewhere (compio-sim), it hops and names its owner.
                let (text, hint) = where_is(&mut send, placement.key_on(k)).await;
                assert_from(&text, k);
                let expected = (serving != k).then_some(k);
                assert_eq!(
                    hint, expected,
                    "a call steered to its owner carries no hint"
                );
                // Another core's key on the same connection: hops, and the
                // response names its owner.
                let other = (k + 1) % n;
                let (text, hint) = where_is(&mut send, placement.key_on(other)).await;
                assert_from(&text, other);
                assert_eq!(hint, Some(other));
            }
        }
        cluster.stop().await;
    });
}

#[test]
fn a_core_out_of_range_is_served_where_it_arrives() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let (stream, reply) = steer(cluster.addrs[1], 7).await;
        assert_eq!(reply, accepted(1));
        let mut send = h2_on(stream).await;
        // Not steered: every call names its owner, and works by the hop.
        for owner in 0..n {
            let (text, hint) = where_is(&mut send, placement.key_on(owner)).await;
            assert_from(&text, owner);
            assert_eq!(hint, Some(owner));
        }
        cluster.stop().await;
    });
}

#[test]
fn connect_to_another_target_is_refused_and_closed() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        let refused: [&[u8]; 4] = [
            b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n",
            b"CONNECT core-01:80 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:80 HTTP/2.0\r\n\r\n",
            b"CONNECT core-1:80 HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc",
        ];
        for head in refused {
            let (stream, reply) = send_head(addr, head).await;
            assert_eq!(reply, REFUSED, "{}", String::from_utf8_lossy(head));
            closed_after(stream).await;
        }
        cluster.stop().await;
    });
}

#[test]
fn garbage_and_silence_close_the_connection() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        // Not CONNECT: served as HTTP/2, which gives up on it.
        let mut garbage = rt::TcpStream::connect(addr).await.unwrap();
        garbage
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        garbage.flush().await.unwrap();
        closed_after(garbage).await;
        // Silence, and a CONNECT head that never ends: closed after 5 s.
        let silent = rt::TcpStream::connect(addr).await.unwrap();
        let mut partial = rt::TcpStream::connect(addr).await.unwrap();
        partial.write_all(b"CONNECT core-1:80 HT").await.unwrap();
        partial.flush().await.unwrap();
        let (silent, partial) =
            futures_util::future::join(closed_after(silent), closed_after(partial)).await;
        for waited in [silent, partial] {
            assert!(waited >= Duration::from_millis(4900), "{waited:?}");
            assert!(waited < Duration::from_secs(20), "{waited:?}");
        }
        cluster.stop().await;
    });
}

/// The Go dialer of the wire spec, byte for byte: the request it writes,
/// and its one-byte reads up to the end of the reply's head.
#[test]
fn the_wire_specs_go_dialer_works() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let addr = cluster.addrs[0];
        let (k, port) = (1, addr.port());
        // fmt.Sprintf("core-%d:%s", k, port), then
        // fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target)
        let target = format!("core-{k}:{port}");
        let wire = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
        let (stream, head) = send_head(addr, wire.as_bytes()).await;
        assert!(head.starts_with(b"HTTP/1.1 200 "), "{head:?}");
        let mut send = h2_on(stream).await;
        let (text, hint) = where_is(&mut send, HashPlacement::new(n).key_on(k)).await;
        assert_from(&text, k);
        assert_eq!(hint, (serving(0, k, n) != k).then_some(k));
        cluster.stop().await;
    });
}

/// A server without `route_by` never parses CONNECT: the bytes go to
/// HTTP/2, which closes the connection without an HTTP/1 reply.
#[test]
fn a_server_without_routing_does_not_steer() {
    rt::test(|| async {
        let cluster = Cluster::start_unrouted(2).await;
        let (stream, reply) = steer(cluster.addrs[0], 1).await;
        assert!(!reply.starts_with(b"HTTP/1.1"), "{reply:?}");
        closed_after(stream).await;
        cluster.stop().await;
    });
}

/// A connection steered to a core whose server has stopped: the accepting
/// core answers, then finds the core's inbox closed and closes the socket,
/// which never reaches HTTP/2.
#[test]
#[cfg(not(compio_sim))]
fn steering_to_a_stopped_core_closes_the_connection() {
    rt::test(|| async {
        let mut cluster = Cluster::hashed(3, plain).await;
        cluster.stop_core(2).await;
        let (stream, reply) = steer(cluster.addrs[0], 2).await;
        assert_eq!(reply, accepted(2));
        closed_after(stream).await;
        // The others still steer.
        let (stream, reply) = steer(cluster.addrs[0], 1).await;
        assert_eq!(reply, accepted(1));
        let mut send = h2_on(stream).await;
        let (text, _) = where_is(&mut send, HashPlacement::new(3).key_on(1)).await;
        assert_from(&text, 1);
        cluster.stop().await;
    });
}

/// Dials racing a server's shutdown: every one that connects is closed.
/// The server stops its listener instead of cancelling the accept in flight,
/// whose connection, if the kernel had just accepted one, compio would leak
/// when the core's runtime is dropped (the dial would hang). Not about
/// steering: it holds for any TCP server, and steering tests dial during
/// shutdown.
///
/// Each dial writes the HTTP/2 preface before it waits. A client that
/// connects just as a listener closes can be left connected to nothing, by
/// the kernel, with no reset until it sends something; writing makes that
/// case end in a reset too, so the test checks only what the server owns.
#[test]
fn every_dial_racing_a_shutdown_is_closed() {
    rt::test(|| async {
        for _ in 0..20 {
            let cluster = Cluster::start_unrouted(1).await;
            let addr = cluster.addrs[0];
            let dials: Vec<_> = (0..8)
                .map(|_| {
                    rt::spawn(async move {
                        let Ok(mut stream) = rt::TcpStream::connect(addr).await else {
                            return;
                        };
                        // A reset here is an end too.
                        let _ = stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
                        let _ = stream.flush().await;
                        let waited = closed_after(stream).await;
                        assert!(waited < Duration::from_secs(5), "{waited:?}");
                    })
                })
                .collect();
            rt::yield_now().await;
            cluster.stop().await;
            for dial in dials {
                dial.await.unwrap();
            }
        }
    });
}

/// Shutting the cluster down while steered connections come in: each is
/// served or closed, and every core's server returns.
#[test]
fn shutdown_while_connections_are_steered() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let addrs = cluster.addrs.clone();
        let mut dials = Vec::new();
        for i in 0..12u32 {
            let addr = addrs[(i % n) as usize];
            dials.push(rt::spawn(async move {
                // The cluster may be gone before the dial, or close it at
                // any point: only an end is expected.
                let Ok(mut stream) = rt::TcpStream::connect(addr).await else {
                    return;
                };
                let target = format!("core-{}:{}", (i + 1) % n, addr.port());
                let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.flush().await;
                closed_after(stream).await;
            }));
        }
        rt::yield_now().await;
        cluster.stop().await;
        for dial in dials {
            dial.await.unwrap();
        }
    });
}

#[cfg(feature = "tls")]
mod tls {
    use std::io;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, ready};

    use grpc_compio::client::{DialTarget, Endpoint, Grpc as Client};
    use grpc_compio::server::Server;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    use super::*;
    use crate::certs::Pki;
    use crate::redirect::{Codec, keyed};

    /// This run's certificates, read on every core's thread. Each run
    /// makes its own, so that on compio-sim every run of a seed draws the
    /// same entropy.
    static PKI: Mutex<Option<Arc<Pki>>> = Mutex::new(None);

    /// Makes this run's certificates.
    fn new_pki() {
        *PKI.lock().unwrap() = Some(Arc::new(Pki::new()));
    }

    fn pki() -> Arc<Pki> {
        PKI.lock()
            .unwrap()
            .clone()
            .expect("the test made its certificates")
    }

    fn with_tls(server: Server) -> Server {
        server.tls_config(pki().server()).unwrap()
    }

    /// A stream that wrote a CONNECT head and hasn't read the reply yet:
    /// writes go out at once (the TLS ClientHello right behind the head),
    /// and reads skip the reply's head, which must be a 200.
    struct Pipelined {
        io: rt::TcpStream,
        head: Vec<u8>,
        done: bool,
    }

    impl AsyncRead for Pipelined {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = &mut *self;
            while !this.done {
                let mut byte = [0u8; 1];
                let mut one = ReadBuf::new(&mut byte);
                ready!(Pin::new(&mut this.io).poll_read(cx, &mut one))?;
                if one.filled().is_empty() {
                    return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                }
                this.head.push(byte[0]);
                if this.head.ends_with(b"\r\n\r\n") {
                    if !this.head.starts_with(b"HTTP/1.1 200 ") {
                        return Poll::Ready(Err(io::Error::other("CONNECT refused")));
                    }
                    this.done = true;
                }
            }
            Pin::new(&mut this.io).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for Pipelined {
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

    /// The cluster at `addr`, as `localhost` for TLS: on compio-sim `addr` is
    /// the cluster machine's, which the certificate doesn't name.
    fn endpoint(addr: SocketAddr) -> Endpoint {
        Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .tls_config(pki().client().domain_name("localhost"))
            .unwrap()
    }

    /// A TLS client whose ClientHello follows `CONNECT core-K` without
    /// waiting for the reply, and an ordinary TLS client.
    #[test]
    fn a_pipelined_client_hello_and_an_ordinary_tls_client() {
        rt::test(|| async {
            new_pki();
            let n = 2;
            let cluster = Cluster::hashed(n, with_tls).await;
            let placement = HashPlacement::new(n);
            let addr = cluster.addrs[0];
            let k = 1;
            let steered = endpoint(addr).connector(move |_target: DialTarget| async move {
                let mut io = rt::TcpStream::connect(addr).await?;
                let target = format!("core-{k}:{}", addr.port());
                let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
                io.write_all(head.as_bytes()).await?;
                Ok(Pipelined {
                    io,
                    head: Vec::new(),
                    done: false,
                })
            });
            let c = Client::new(steered.connect_lazy());
            let reply = c
                .unary(
                    keyed(msg(0), placement.key_on(k)),
                    "/test.Shard/Where",
                    Codec::default(),
                )
                .await
                .unwrap();
            // Served on core 1, it needs no hint; compio-sim serves it on
            // core 0, and the call hops.
            let hinted = reply.metadata().get("compio-owner-core").is_some();
            assert_eq!(hinted, !super::MOVES_SOCKETS);
            assert_from(&reply.into_inner().text, k);
            // An ordinary TLS client to the same core: unaffected.
            let plain = Client::new(endpoint(addr).connect_lazy());
            let reply = plain
                .unary(
                    keyed(msg(0), placement.key_on(k)),
                    "/test.Shard/Where",
                    Codec::default(),
                )
                .await
                .unwrap();
            let hint = reply.metadata().get("compio-owner-core").cloned();
            assert_eq!(hint.unwrap().to_str().unwrap(), k.to_string());
            assert_from(&reply.into_inner().text, k);
            c.inner().close();
            plain.inner().close();
            cluster.stop().await;
        });
    }
}
