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

mod behind_the_head;
mod heads;
mod stop;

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
