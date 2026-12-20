//! CONNECT steering at its edges: targets out of range or not a core at all,
//! the 1 KiB and 5 s limits, heads split into tiny writes, bytes pipelined
//! behind the head, connections that never say CONNECT, TLS after the
//! reply, and many steered connections at once.
//!
//! The ordinary paths are in `steering.rs`. These run on compio only, where
//! sockets really move to the core a CONNECT names.

use crate::common;

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use common::placements::HashPlacement;
use common::{framed_msg, request};
use grpc_compio::{Code, rt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use super::redirect::{Cluster, Msg, assert_from, msg, plain};

/// The reply to a refused CONNECT.
const REFUSED: &[u8] =
    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

/// The HTTP/2 connection preface and an empty SETTINGS frame.
const H2_START: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00";

fn accepted(core: u32) -> Vec<u8> {
    format!("HTTP/1.1 200 OK\r\nX-Core-Id: {core}\r\n\r\n").into_bytes()
}

/// `CONNECT core-<core>:<port>`, as the wire spec writes it.
fn connect_head(addr: SocketAddr, core: u32) -> Vec<u8> {
    let target = format!("core-{core}:{}", addr.port());
    format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n").into_bytes()
}

/// A connection to `addr` with Nagle off, so that each write leaves as its
/// own segment.
fn dial_nodelay(addr: SocketAddr) -> rt::TcpStream {
    let std = std::net::TcpStream::connect(addr).unwrap();
    std.set_nodelay(true).unwrap();
    std.set_nonblocking(true).unwrap();
    rt::TcpStream::from_std(std).unwrap()
}

/// Reads one byte at a time up to the end of a reply head, or the
/// connection's end, so nothing after the head is read.
async fn read_head(stream: &mut rt::TcpStream) -> Vec<u8> {
    let mut reply = Vec::new();
    let mut byte = [0u8; 1];
    while !reply.ends_with(b"\r\n\r\n") && reply.len() <= 1024 {
        match stream.read(&mut byte).await {
            Ok(1) => reply.push(byte[0]),
            _ => break,
        }
    }
    reply
}

/// Sends `head` in one write on a new connection to `addr`, and reads the
/// reply's head.
async fn send_head(addr: SocketAddr, head: &[u8]) -> (rt::TcpStream, Vec<u8>) {
    let mut stream = rt::TcpStream::connect(addr).await.unwrap();
    stream.write_all(head).await.unwrap();
    stream.flush().await.unwrap();
    let reply = read_head(&mut stream).await;
    (stream, reply)
}

/// Steers a new connection to `addr` to `core`.
async fn steer(addr: SocketAddr, core: u32) -> (rt::TcpStream, Vec<u8>) {
    send_head(addr, &connect_head(addr, core)).await
}

/// HTTP/2 on a connection, its task running on its own.
async fn h2_on<T>(stream: T) -> h2::client::SendRequest<Bytes>
where
    T: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let (send, conn) = h2::client::handshake(stream).await.unwrap();
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    send
}

/// Calls `Where` for `key`: the answering `core/thread`, and the owner core
/// the response names.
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

/// Checks that a call for core `k`'s key on `send` runs on core `k` without
/// a hop (no hint), so the connection is served there.
async fn assert_served_on(send: &mut h2::client::SendRequest<Bytes>, k: u32, n: u32) {
    let (text, hint) = where_is(send, HashPlacement::new(n).key_on(k)).await;
    assert_from(&text, k);
    assert_eq!(hint, None, "a call on its owner's connection hopped");
}

/// Reads until the server closes the connection (an end or a reset): what
/// it sent meanwhile, and how long that took.
async fn closed_after(mut stream: rt::TcpStream) -> (Vec<u8>, Duration) {
    let started = rt::now();
    let mut sent = Vec::new();
    let mut buf = [0u8; 1024];
    rt::timeout(Duration::from_secs(30), async {
        while let Ok(n @ 1..) = stream.read(&mut buf).await {
            sent.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .expect("the server closes the connection");
    (sent, rt::now() - started)
}

/// A CONNECT to a core this server doesn't have is answered `200` naming
/// the accepting core, which serves the connection: every call works, by the
/// hop where it must.
#[test]
fn an_out_of_range_core_is_served_on_the_accepting_core() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let addr = cluster.addrs[accepting as usize];
            for k in [n, n + 1, 1000, u32::MAX] {
                let (stream, reply) = steer(addr, k).await;
                assert_eq!(
                    reply,
                    accepted(accepting),
                    "core-{k} on core {accepting}: {}",
                    String::from_utf8_lossy(&reply)
                );
                let mut send = h2_on(stream).await;
                // Not steered: every call names its owner, the accepting
                // core's own too, and works by the hop.
                for owner in 0..n {
                    let (text, hint) = where_is(&mut send, placement.key_on(owner)).await;
                    assert_from(&text, owner);
                    assert_eq!(hint, Some(owner), "core-{k} on core {accepting}");
                }
            }
        }
        cluster.stop().await;
    });
}

/// Every CONNECT target that isn't `core-<K>:<port>`, spelled exactly so,
/// is answered `400` and closed: the server is never an open proxy, and
/// nothing written after the head is answered or forwarded.
#[test]
fn any_other_connect_target_is_refused_and_closed() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        let port = addr.port();
        let targets = [
            // Hosts.
            "example.com:443".to_owned(),
            format!("127.0.0.1:{port}"),
            format!("localhost:{port}"),
            "[::1]:443".to_owned(),
            "core.example.com:443".to_owned(),
            format!("CORE-1:{port}"),
            // core-1 with a bad port.
            "core-1".to_owned(),
            "core-1:".to_owned(),
            "core-1:65536".to_owned(),
            "core-1:99999".to_owned(),
            "core-1:-1".to_owned(),
            "core-1:+80".to_owned(),
            "core-1:http".to_owned(),
            "core-1:080".to_owned(),
            format!("core-1:{port}:{port}"),
            // core- with no number, or a number that isn't one.
            format!("core-:{port}"),
            format!("core-x:{port}"),
            format!("core-1x:{port}"),
            format!("core-0x1:{port}"),
            format!("core-+1:{port}"),
            // Negative.
            format!("core--1:{port}"),
            format!("core--0:{port}"),
            // Huge: past u32, and past u64.
            format!("core-4294967296:{port}"),
            format!("core-18446744073709551616:{port}"),
            format!("core-{}:{port}", "9".repeat(200)),
        ];
        for target in &targets {
            let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
            let (mut stream, reply) = send_head(addr, head.as_bytes()).await;
            assert_eq!(
                reply,
                REFUSED,
                "{target}: {}",
                String::from_utf8_lossy(&reply)
            );
            // What a proxy would forward: never answered.
            let _ = stream
                .write_all(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
                .await;
            let (sent, _) = closed_after(stream).await;
            assert!(
                sent.is_empty(),
                "{target}: {}",
                String::from_utf8_lossy(&sent)
            );
        }
        // The server still serves.
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let mut send = h2_on(stream).await;
        let (text, _) = where_is(&mut send, HashPlacement::new(2).key_on(1)).await;
        assert_from(&text, 1);
        cluster.stop().await;
    });
}

/// A head of exactly 1 KiB, `\r\n\r\n` included, is steered; one byte more
/// is refused and closed at once, long before the 5 s deadline.
#[test]
fn a_head_over_1_kib_is_closed() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let addr = cluster.addrs[0];
        let padded = |len: usize| {
            let start = format!("CONNECT core-1:{} HTTP/1.1\r\nX-Pad: ", addr.port());
            let pad = "a".repeat(len - start.len() - 4);
            format!("{start}{pad}\r\n\r\n").into_bytes()
        };
        let head = padded(1024);
        assert_eq!(head.len(), 1024);
        let (stream, reply) = send_head(addr, &head).await;
        assert_eq!(reply, accepted(1), "{}", String::from_utf8_lossy(&reply));
        let mut send = h2_on(stream).await;
        assert_served_on(&mut send, 1, n).await;

        for len in [1025, 4096] {
            let (stream, reply) = send_head(addr, &padded(len)).await;
            assert!(
                reply.is_empty() || reply == REFUSED,
                "{len}: {}",
                String::from_utf8_lossy(&reply)
            );
            let (_, waited) = closed_after(stream).await;
            assert!(waited < Duration::from_secs(3), "{len}: {waited:?}");
        }
        // A head with no end in sight, past 1 KiB: the same.
        let mut stream = rt::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("CONNECT core-1:{} HTTP/1.1\r\n", addr.port()).as_bytes())
            .await
            .unwrap();
        stream.write_all(&[b'a'; 2048]).await.unwrap();
        stream.flush().await.unwrap();
        let (_, waited) = closed_after(stream).await;
        assert!(waited < Duration::from_secs(3), "{waited:?}");
        cluster.stop().await;
    });
}

/// A head that keeps coming but never ends is closed 5 s after the
/// connection opened: the deadline is for the whole head, not between
/// writes.
#[test]
fn a_head_that_trickles_in_is_closed_at_the_deadline() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        let started = rt::now();
        let mut stream = dial_nodelay(addr);
        stream
            .write_all(format!("CONNECT core-1:{} HTTP/1.1\r\n", addr.port()).as_bytes())
            .await
            .unwrap();
        let mut buf = [0u8; 64];
        let closed = loop {
            assert!(
                rt::now() - started < Duration::from_secs(20),
                "never closed"
            );
            // One short header line every 400 ms: 26 of them stay under 1 KiB.
            match rt::timeout(Duration::from_millis(400), stream.read(&mut buf)).await {
                Ok(Ok(0) | Err(_)) => break rt::now() - started,
                Ok(Ok(n)) => panic!("an answer: {:?}", String::from_utf8_lossy(&buf[..n])),
                Err(_) => {
                    if stream.write_all(b"X-Wait: a\r\n").await.is_err() {
                        break rt::now() - started;
                    }
                }
            }
        };
        assert!(closed >= Duration::from_millis(4800), "{closed:?}");
        assert!(closed < Duration::from_secs(9), "{closed:?}");
        cluster.stop().await;
    });
}

/// A CONNECT head sent one byte per segment is steered all the same, to
/// every core, from every core.
#[test]
fn a_connect_split_into_one_byte_writes_is_steered() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        for accepting in 0..n {
            let addr = cluster.addrs[accepting as usize];
            for k in 0..n {
                let mut stream = dial_nodelay(addr);
                for byte in connect_head(addr, k) {
                    stream.write_all(&[byte]).await.unwrap();
                    stream.flush().await.unwrap();
                    rt::sleep(Duration::from_millis(1)).await;
                }
                let reply = read_head(&mut stream).await;
                assert_eq!(reply, accepted(k), "{}", String::from_utf8_lossy(&reply));
                let mut send = h2_on(stream).await;
                assert_served_on(&mut send, k, n).await;
            }
        }
        cluster.stop().await;
    });
}

/// A stream whose first write carries a CONNECT head in front of the
/// caller's bytes, in the same `write`, and whose reads skip the reply's
/// head, which must be the one expected.
struct Glued {
    io: rt::TcpStream,
    /// The head, until the first write sends it with the caller's bytes.
    head: Option<Vec<u8>>,
    /// The first write in flight: what is left of it, and how many of the
    /// caller's bytes it carries.
    sending: Option<(Vec<u8>, usize)>,
    reply: Vec<u8>,
    expected: Vec<u8>,
}

impl Glued {
    fn new(io: rt::TcpStream, head: Vec<u8>, expected: Vec<u8>) -> Self {
        Glued {
            io,
            head: Some(head),
            sending: None,
            reply: Vec::new(),
            expected,
        }
    }
}

impl AsyncRead for Glued {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        while this.reply.len() < this.expected.len() {
            let mut byte = [0u8; 1];
            let mut one = ReadBuf::new(&mut byte);
            ready!(Pin::new(&mut this.io).poll_read(cx, &mut one))?;
            if one.filled().is_empty() {
                return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
            }
            this.reply.push(byte[0]);
            if !this.expected.starts_with(&this.reply) {
                let reply = String::from_utf8_lossy(&this.reply).into_owned();
                return Poll::Ready(Err(io::Error::other(format!("CONNECT reply: {reply:?}"))));
            }
        }
        Pin::new(&mut this.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Glued {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if let Some(mut head) = this.head.take() {
            head.extend_from_slice(buf);
            this.sending = Some((head, buf.len()));
        }
        if let Some((pending, carried)) = &mut this.sending {
            while !pending.is_empty() {
                let n = ready!(Pin::new(&mut this.io).poll_write(cx, pending))?;
                pending.drain(..n);
            }
            let carried = *carried;
            this.sending = None;
            return Poll::Ready(Ok(carried));
        }
        Pin::new(&mut this.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// What the client sends after `\r\n\r\n` in the same write as the head
/// goes with the connection, to whichever core serves it: the raw HTTP/2
/// preface is answered with the server's SETTINGS, and a whole HTTP/2
/// client works.
#[test]
fn bytes_behind_the_head_in_the_same_write_are_kept() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let addr = cluster.addrs[0];
        // Core 0 itself, another core, and one out of range.
        for (k, serving) in [(0, 0), (1, 1), (2, 2), (9, 0)] {
            // Raw: the server's first frame follows the reply.
            let mut head = connect_head(addr, k);
            head.extend_from_slice(H2_START);
            let (mut stream, reply) = send_head(addr, &head).await;
            assert_eq!(
                reply,
                accepted(serving),
                "{}",
                String::from_utf8_lossy(&reply)
            );
            let mut frame = [0u8; 9];
            rt::timeout(Duration::from_secs(5), stream.read_exact(&mut frame))
                .await
                .expect("the server answers the pipelined preface")
                .unwrap();
            assert_eq!(frame[3], 0x04, "not a SETTINGS frame: {frame:?}");

            // A whole HTTP/2 client.
            let io = rt::TcpStream::connect(addr).await.unwrap();
            let glued = Glued::new(io, connect_head(addr, k), accepted(serving));
            let mut send = h2_on(glued).await;
            if serving == k {
                assert_served_on(&mut send, k, n).await;
            }
            let other = (serving + 1) % n;
            let (text, hint) = where_is(&mut send, placement.key_on(other)).await;
            assert_from(&text, other);
            assert_eq!(hint, Some(other));
        }
        cluster.stop().await;
    });
}

/// A stream that writes its first `slow` bytes one at a time, then as asked.
struct Dribble {
    io: rt::TcpStream,
    slow: usize,
    /// A byte was written and not flushed yet.
    unflushed: bool,
}

impl Dribble {
    fn new(io: rt::TcpStream, slow: usize) -> Self {
        Dribble {
            io,
            slow,
            unflushed: false,
        }
    }
}

impl AsyncRead for Dribble {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Dribble {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        // Each byte leaves as its own segment: flush it before the next.
        if this.unflushed {
            ready!(Pin::new(&mut this.io).poll_flush(cx))?;
            this.unflushed = false;
        }
        if this.slow == 0 || buf.is_empty() {
            return Pin::new(&mut this.io).poll_write(cx, buf);
        }
        let n = ready!(Pin::new(&mut this.io).poll_write(cx, &buf[..1]))?;
        this.slow -= n;
        this.unflushed = true;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// On a server that steers, an HTTP/2 connection that never says CONNECT
/// is served as before, its preface whole even when it comes a byte at a
/// time: calls run, hopping to their owner.
#[test]
fn http2_without_connect_is_served_unchanged() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for slow in [0, 64] {
            let io = dial_nodelay(cluster.addrs[0]);
            let mut send = h2_on(Dribble::new(io, slow)).await;
            for owner in 0..n {
                let (text, hint) = where_is(&mut send, placement.key_on(owner)).await;
                assert_from(&text, owner);
                assert_eq!(hint, Some(owner), "slow {slow}");
            }
        }
        // The raw preface, one byte per segment: the server's SETTINGS come
        // back.
        let mut stream = dial_nodelay(cluster.addrs[1]);
        for &byte in H2_START {
            stream.write_all(&[byte]).await.unwrap();
            stream.flush().await.unwrap();
            rt::sleep(Duration::from_millis(1)).await;
        }
        let mut frame = [0u8; 9];
        rt::timeout(Duration::from_secs(5), stream.read_exact(&mut frame))
            .await
            .expect("the server answers the preface")
            .unwrap();
        assert_eq!(frame[3], 0x04, "not a SETTINGS frame: {frame:?}");
        // Dropped first: held, it would keep the stop waiting a second for
        // its GOAWAY to be acknowledged.
        drop(stream);
        cluster.stop().await;
    });
}

/// A server without `route_by` doesn't steer: a CONNECT, to a core or to a
/// host, goes to HTTP/2, which closes it without an HTTP/1 reply, at once
/// rather than at a deadline, and the server keeps serving.
#[test]
fn a_server_without_routing_closes_a_connect_promptly() {
    rt::test(|| async {
        let cluster = Cluster::start_unrouted(2).await;
        let addr = cluster.addrs[0];
        let heads = [
            connect_head(addr, 1),
            connect_head(addr, 7),
            b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n".to_vec(),
        ];
        for head in &heads {
            let (stream, reply) = send_head(addr, head).await;
            assert!(!reply.starts_with(b"HTTP/1."), "{reply:?}");
            let (_, waited) = closed_after(stream).await;
            assert!(waited < Duration::from_secs(3), "{waited:?}");
        }
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let mut send = h2_on(stream).await;
        let (text, hint) = where_is(&mut send, HashPlacement::new(2).key_on(1)).await;
        // No routing: the call runs where it arrives.
        assert_from(&text, 0);
        assert_eq!(hint, None);
        cluster.stop().await;
    });
}

/// Many connections steered at once, to every core from every core, each
/// served on its core: its own key's calls run there without a hop, and
/// another core's key hops.
#[test]
fn many_concurrent_steered_connections_land_on_their_core() {
    rt::test(|| async {
        let n = 3;
        let per_pair = 6;
        let cluster = Cluster::hashed(n, plain).await;
        let mut dials = Vec::new();
        for accepting in 0..n {
            for k in 0..n {
                for _ in 0..per_pair {
                    let addr = cluster.addrs[accepting as usize];
                    dials.push(rt::spawn(async move {
                        let (stream, reply) = steer(addr, k).await;
                        assert_eq!(reply, accepted(k), "{}", String::from_utf8_lossy(&reply));
                        let mut send = h2_on(stream).await;
                        let placement = HashPlacement::new(n);
                        for _ in 0..3 {
                            assert_served_on(&mut send, k, n).await;
                        }
                        let other = (k + 1) % n;
                        let (text, hint) = where_is(&mut send, placement.key_on(other)).await;
                        assert_from(&text, other);
                        assert_eq!(hint, Some(other));
                    }));
                }
            }
        }
        for dial in dials {
            dial.await.unwrap();
        }
        cluster.stop().await;
    });
}

/// Stops `cluster`, failing if that takes longer than `limit`.
async fn stop_within(cluster: Cluster, limit: Duration, state: &str) {
    let started = rt::now();
    rt::timeout(limit, cluster.stop())
        .await
        .unwrap_or_else(|_| panic!("the stop still waits after {limit:?} on {state}"));
    eprintln!("stopped after {:?} on {state}", rt::now() - started);
}

/// What a raw HTTP/2 client does once its preface and SETTINGS are out
/// and it has read the server's SETTINGS.
#[derive(Clone, Copy, Debug)]
enum Peer {
    /// Nothing more: no SETTINGS ACK, no reads.
    Silent,
    /// ACKs the server's SETTINGS, then nothing.
    AcksSettings,
    /// ACKs the SETTINGS and reads every frame (the GOAWAY, the PING), but
    /// answers none.
    ReadsOnly,
    /// ACKs the SETTINGS and every PING, as a live client does.
    AnswersPings,
}

const SETTINGS_ACK: &[u8] = b"\x00\x00\x00\x04\x01\x00\x00\x00\x00";

/// Reads one frame: its type, flags and payload.
async fn read_frame(stream: &mut rt::TcpStream) -> io::Result<(u8, u8, Vec<u8>)> {
    let mut header = [0u8; 9];
    stream.read_exact(&mut header).await?;
    let len = usize::from(header[0]) << 16 | usize::from(header[1]) << 8 | usize::from(header[2]);
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    Ok((header[3], header[4], payload))
}

/// Opens a raw HTTP/2 connection with no streams to `addr`, reads the
/// server's SETTINGS, and leaves it to `peer`: the connection, held open
/// until the returned task ends (when the server closes it), or for as
/// long as the returned stream lives.
async fn raw_h2(addr: SocketAddr, peer: Peer) -> (Option<rt::TcpStream>, rt::JoinHandle<()>) {
    let mut stream = rt::TcpStream::connect(addr).await.unwrap();
    stream.write_all(H2_START).await.unwrap();
    stream.flush().await.unwrap();
    let (kind, _, _) = rt::timeout(Duration::from_secs(5), read_frame(&mut stream))
        .await
        .expect("the server answers the preface")
        .unwrap();
    assert_eq!(kind, 0x04, "not a SETTINGS frame");
    if !matches!(peer, Peer::Silent) {
        stream.write_all(SETTINGS_ACK).await.unwrap();
        stream.flush().await.unwrap();
    }
    if matches!(peer, Peer::Silent | Peer::AcksSettings) {
        return (Some(stream), rt::spawn(async {}));
    }
    let task = rt::spawn(async move {
        while let Ok((kind, flags, payload)) = read_frame(&mut stream).await {
            // An unacknowledged PING.
            if kind == 0x06 && flags & 0x01 == 0 && matches!(peer, Peer::AnswersPings) {
                let mut ack = b"\x00\x00\x08\x06\x01\x00\x00\x00\x00".to_vec();
                ack.extend_from_slice(&payload);
                if stream.write_all(&ack).await.is_err() || stream.flush().await.is_err() {
                    break;
                }
            }
        }
    });
    (None, task)
}

/// Stops a cluster serving one raw HTTP/2 connection left to `peer`,
/// within 15 s.
async fn stop_with_raw_h2(cluster: Cluster, peer: Peer) {
    let (held, task) = raw_h2(cluster.addrs[1], peer).await;
    stop_within(cluster, Duration::from_secs(15), &format!("{peer:?}")).await;
    drop(held);
    task.await.unwrap();
}

/// A client that stops in the middle of a CONNECT head doesn't hold up a
/// graceful stop: the head limit, if not the shutdown itself, closes it.
#[test]
fn a_connect_head_held_open_does_not_stall_the_stop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        let mut held = rt::TcpStream::connect(addr).await.unwrap();
        held.write_all(format!("CONNECT core-1:{} HTTP/1.1\r\n", addr.port()).as_bytes())
            .await
            .unwrap();
        held.flush().await.unwrap();
        rt::sleep(Duration::from_millis(100)).await;
        stop_within(cluster, Duration::from_secs(15), "a half-sent CONNECT head").await;
        drop(held);
    });
}

/// Connections answered `200` that never start HTTP/2 (steered to the
/// accepting core, to another core, and out of range) don't hold up a
/// graceful stop.
#[test]
fn a_steered_connection_without_a_preface_does_not_stall_the_stop() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let addr = cluster.addrs[0];
        let mut held = Vec::new();
        for (k, serving) in [(0, 0), (1, 1), (9, 0)] {
            let (stream, reply) = steer(addr, k).await;
            assert_eq!(
                reply,
                accepted(serving),
                "{}",
                String::from_utf8_lossy(&reply)
            );
            held.push(stream);
        }
        rt::sleep(Duration::from_millis(100)).await;
        stop_within(
            cluster,
            Duration::from_secs(15),
            "steered connections without a preface",
        )
        .await;
        drop(held);
    });
}

/// A live HTTP/2 connection with no streams lets a graceful stop finish
/// when its client answers the GOAWAY's PING.
#[test]
fn a_client_that_answers_pings_lets_the_stop_finish() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        stop_with_raw_h2(cluster, Peer::AnswersPings).await;
    });
}

/// A live HTTP/2 connection with no streams whose client goes silent after
/// the preface, without acknowledging the server's SETTINGS, doesn't hold
/// up a graceful stop for long: it has no calls to finish, and once the
/// GOAWAY goes unacknowledged for a second, the server closes it.
#[test]
fn a_silent_http2_connection_does_not_stall_the_stop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        stop_with_raw_h2(cluster, Peer::Silent).await;
    });
}

/// The same, with the server's SETTINGS acknowledged before the client
/// goes silent.
#[test]
fn a_silent_http2_connection_that_acked_settings_does_not_stall_the_stop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        stop_with_raw_h2(cluster, Peer::AcksSettings).await;
    });
}

/// The same with a client that reads everything the server sends, so no
/// write of the server's can block, but answers no PING.
#[test]
fn a_client_that_reads_but_ignores_pings_does_not_stall_the_stop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        stop_with_raw_h2(cluster, Peer::ReadsOnly).await;
    });
}

/// Graceful stops in general, not steering: a plain server without
/// `route_by`, which never parses CONNECT, isn't held up either.
#[test]
fn a_silent_http2_connection_does_not_stall_a_server_without_routing() {
    rt::test(|| async {
        let cluster = Cluster::start_unrouted(2).await;
        stop_with_raw_h2(cluster, Peer::Silent).await;
    });
}

/// A connection that drops every PING the server sends before HTTP/2 sees
/// it, so the client never acknowledges one, the GOAWAY's included.
struct NoPings {
    io: rt::TcpStream,
    /// Read, not yet split into whole frames.
    raw: Vec<u8>,
    /// Whole frames to hand out, and how much of them was.
    ready: Vec<u8>,
    at: usize,
}

impl NoPings {
    fn new(io: rt::TcpStream) -> Self {
        NoPings {
            io,
            raw: Vec::new(),
            ready: Vec::new(),
            at: 0,
        }
    }
}

impl AsyncRead for NoPings {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            if this.at < this.ready.len() {
                let n = (this.ready.len() - this.at).min(buf.remaining());
                buf.put_slice(&this.ready[this.at..this.at + n]);
                this.at += n;
                return Poll::Ready(Ok(()));
            }
            this.ready.clear();
            this.at = 0;
            while this.raw.len() >= 9 {
                let len = usize::from(this.raw[0]) << 16
                    | usize::from(this.raw[1]) << 8
                    | usize::from(this.raw[2]);
                if this.raw.len() < 9 + len {
                    break;
                }
                let frame: Vec<u8> = this.raw.drain(..9 + len).collect();
                // A PING that isn't an ACK.
                if !(frame[3] == 0x06 && frame[4] & 0x01 == 0) {
                    this.ready.extend_from_slice(&frame);
                }
            }
            if !this.ready.is_empty() {
                continue;
            }
            let mut chunk = [0u8; 4096];
            let mut read = ReadBuf::new(&mut chunk);
            ready!(Pin::new(&mut this.io).poll_read(cx, &mut read))?;
            if read.filled().is_empty() {
                return Poll::Ready(Ok(()));
            }
            this.raw.extend_from_slice(read.filled());
        }
    }
}

impl AsyncWrite for NoPings {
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

/// Sends `value` on an Echo call and waits for its echo.
async fn echo(body: &mut h2::SendStream<Bytes>, answers: &mut h2::RecvStream, value: i64) {
    body.send_data(framed_msg(&msg(value)), false).unwrap();
    let answer = rt::timeout(Duration::from_secs(5), answers.data())
        .await
        .expect("an echo")
        .unwrap()
        .unwrap();
    assert!(answer.len() > 5, "{answer:?}");
}

/// The bound is only on waiting for the GOAWAY's acknowledgement: a call
/// still running when a client that never acknowledges it is told to go
/// away runs on, for as long as it needs, and the stop ends once it has.
#[test]
fn a_call_in_flight_outlives_the_acknowledgement_wait() {
    rt::test(|| async {
        let cluster = Cluster::start_unrouted(2).await;
        let io = rt::TcpStream::connect(cluster.addrs[0]).await.unwrap();
        let send = h2_on(NoPings::new(io)).await;
        let mut send = send.ready().await.unwrap();
        let (response, mut body) = send
            .send_request(request("/test.Shard/Echo", &[]), false)
            .unwrap();
        let response = rt::timeout(Duration::from_secs(5), response)
            .await
            .expect("response headers")
            .unwrap();
        let mut answers = response.into_body();
        echo(&mut body, &mut answers, 1).await;

        let stopped = std::rc::Rc::new(std::cell::Cell::new(false));
        let stopping = {
            let stopped = stopped.clone();
            rt::spawn(async move {
                cluster.stop().await;
                stopped.set(true);
            })
        };
        // Well past the wait for the acknowledgement: the call goes on.
        rt::sleep(Duration::from_millis(2500)).await;
        assert!(!stopped.get(), "the stop cut a call in flight short");
        echo(&mut body, &mut answers, 2).await;
        // The call ends, and with it the stop.
        body.send_data(Bytes::new(), true).unwrap();
        while let Some(chunk) = rt::timeout(Duration::from_secs(5), answers.data())
            .await
            .expect("the rest of the call")
        {
            chunk.unwrap();
        }
        let trailers = answers.trailers().await.unwrap().expect("trailers");
        assert_eq!(trailers.get("grpc-status").unwrap(), "0", "{trailers:?}");
        rt::timeout(Duration::from_secs(10), stopping)
            .await
            .expect("the stop ends once the call has")
            .unwrap();
    });
}

#[cfg(feature = "tls")]
mod tls {
    use std::sync::OnceLock;

    use grpc_compio::client::{DialTarget, Endpoint, Grpc as Client};
    use grpc_compio::server::Server;

    use super::*;
    use crate::certs::Pki;
    use crate::redirect::{Codec, hint, keyed};

    fn pki() -> &'static Pki {
        static PKI: OnceLock<Pki> = OnceLock::new();
        PKI.get_or_init(Pki::new)
    }

    fn with_tls(server: Server) -> Server {
        server.tls_config(pki().server()).unwrap()
    }

    fn endpoint(addr: SocketAddr) -> Endpoint {
        Endpoint::from_shared(format!("https://localhost:{}", addr.port()))
            .unwrap()
            .tls_config(pki().client())
            .unwrap()
    }

    /// Calls `Where` for core `k`'s key on `c`: checks it ran on `k`, and
    /// returns the hint.
    async fn call_on(c: &Client<grpc_compio::client::Channel>, k: u32, n: u32) -> Option<u32> {
        let reply = c
            .unary(
                keyed(msg(0), HashPlacement::new(n).key_on(k)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        let hinted = hint(reply.metadata());
        assert_from(&reply.into_inner().text, k);
        hinted
    }

    /// Steer first, read the `200`, then the TLS handshake: every call on
    /// the connection runs on core K without a hop, from every accepting
    /// core.
    #[test]
    fn tls_after_connect_lands_on_core_k() {
        rt::test(|| async {
            let n = 3;
            let cluster = Cluster::hashed(n, with_tls).await;
            for accepting in 0..n {
                let addr = cluster.addrs[accepting as usize];
                for k in 0..n {
                    let steered = endpoint(addr).connector(move |_: DialTarget| async move {
                        let (stream, reply) = steer(addr, k).await;
                        if reply != accepted(k) {
                            let reply = String::from_utf8_lossy(&reply).into_owned();
                            return Err(io::Error::other(format!("CONNECT reply: {reply:?}")));
                        }
                        Ok(stream)
                    });
                    let c = Client::new(steered.connect_lazy());
                    for _ in 0..2 {
                        assert_eq!(call_on(&c, k, n).await, None, "{accepting} -> {k}");
                    }
                    c.inner().close();
                }
            }
            cluster.stop().await;
        });
    }

    /// The TLS ClientHello in the same write as the CONNECT head, and a TLS
    /// client that sends its records a byte at a time without CONNECT.
    #[test]
    fn a_client_hello_in_the_same_write_and_tls_without_connect() {
        rt::test(|| async {
            let n = 2;
            let cluster = Cluster::hashed(n, with_tls).await;
            let addr = cluster.addrs[0];
            let k = 1;
            let glued = endpoint(addr).connector(move |_: DialTarget| async move {
                let io = rt::TcpStream::connect(addr).await?;
                Ok(Glued::new(io, connect_head(addr, k), accepted(k)))
            });
            let c = Client::new(glued.connect_lazy());
            assert_eq!(call_on(&c, k, n).await, None);
            c.inner().close();

            let dribble = endpoint(addr).connector(move |_: DialTarget| async move {
                Ok(Dribble::new(dial_nodelay(addr), 64))
            });
            let c = Client::new(dribble.connect_lazy());
            // Not steered: every call names its owner.
            assert_eq!(call_on(&c, k, n).await, Some(k));
            assert_eq!(call_on(&c, 0, n).await, Some(0));
            c.inner().close();
            cluster.stop().await;
        });
    }
}
