//! Stopping with connections in every state: open heads, missing prefaces, silent or ping-ignoring peers, calls in flight; and steering over TLS.

use super::*;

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
        held.write_all(format!("CONNECT slot-1:{} HTTP/1.1\r\n", addr.port()).as_bytes())
            .await
            .unwrap();
        held.flush().await.unwrap();
        rt::sleep(Duration::from_millis(100)).await;
        stop_within(cluster, Duration::from_secs(15), "a half-sent CONNECT head").await;
        drop(held);
    });
}

/// Connections answered `200` that never start HTTP/2 (steered to the
/// accepting slot, to another slot, and out of range) don't hold up a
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

    use grpc_compio::client::{ConnectTarget, Endpoint, Grpc as Client};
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

    /// Calls `Where` for slot `k`'s key on `c`: checks it ran on `k`, and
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
    /// the connection runs on slot K without a hop, from every accepting
    /// slot.
    #[test]
    fn tls_after_connect_lands_on_slot_k() {
        rt::test(|| async {
            let n = 3;
            let cluster = Cluster::hashed(n, with_tls).await;
            for accepting in 0..n {
                let addr = cluster.addrs[accepting as usize];
                for k in 0..n {
                    let steered = endpoint(addr).connector(move |_: ConnectTarget| async move {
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
            let glued = endpoint(addr).connector(move |_: ConnectTarget| async move {
                let io = rt::TcpStream::connect(addr).await?;
                Ok(Glued::new(io, connect_head(addr, k), accepted(k)))
            });
            let c = Client::new(glued.connect_lazy());
            assert_eq!(call_on(&c, k, n).await, None);
            c.inner().close();

            let dribble = endpoint(addr).connector(move |_: ConnectTarget| async move {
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
