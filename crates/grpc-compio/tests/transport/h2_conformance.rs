//! HTTP/2 stream errors that h2spec checks, sent over raw frames: on a live
//! gRPC call, and on h2spec's own requests, which aren't gRPC (the server
//! refuses those only after a pause, so their bad frames arrive first).

use crate::common;

use common::*;
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Response, Status};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

/// Echoes `/t.Svc/Echo`.
#[derive(Clone, Default)]
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "t.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Num, Num>::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
    }
}

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const RST_STREAM: u8 = 0x3;
const SETTINGS: u8 = 0x4;
const GOAWAY: u8 = 0x7;
const WINDOW_UPDATE: u8 = 0x8;
const ACK: u8 = 0x1;
const END_STREAM: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const INITIAL_WINDOW_SIZE: u16 = 0x4;
const PROTOCOL_ERROR: u32 = 0x1;
const FLOW_CONTROL_ERROR: u32 = 0x3;

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_be_bytes();
    let mut out = vec![len[1], len[2], len[3], kind, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Writes `bytes` and flushes them.
async fn send(io: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) {
    io.write_all(bytes).await.unwrap();
    io.flush().await.unwrap();
}

/// A frame's type, flags, stream and payload.
type Frame = (u8, u8, u32, Vec<u8>);

async fn read_frame(io: &mut (impl AsyncRead + Unpin)) -> Option<Frame> {
    let mut head = [0u8; 9];
    io.read_exact(&mut head).await.ok()?;
    let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
    let mut payload = vec![0u8; len];
    io.read_exact(&mut payload).await.ok()?;
    let stream = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
    Some((head[3], head[4], stream, payload))
}

/// Connects to `addr` as a raw HTTP/2 client with `settings`, and ACKs the
/// server's SETTINGS.
async fn raw_client(addr: std::net::SocketAddr, settings: &[(u16, u32)]) -> rt::TcpStream {
    let mut io = rt::TcpStream::connect(addr).await.unwrap();
    let mut payload = Vec::new();
    for (id, value) in settings {
        payload.extend_from_slice(&id.to_be_bytes());
        payload.extend_from_slice(&value.to_be_bytes());
    }
    let mut hello = PREFACE.to_vec();
    hello.extend(frame(SETTINGS, 0, 0, &payload));
    send(&mut io, &hello).await;
    loop {
        let (kind, flags, ..) = read_frame(&mut io).await.expect("the server's SETTINGS");
        if kind == SETTINGS && flags & ACK == 0 {
            break;
        }
    }
    send(&mut io, &frame(SETTINGS, ACK, 0, &[])).await;
    io
}

/// An HPACK string literal, not Huffman-coded.
fn literal(out: &mut Vec<u8>, s: &str) {
    assert!(s.len() < 127);
    out.push(s.len() as u8);
    out.extend_from_slice(s.as_bytes());
}

/// A gRPC request header block for `/t.Svc/Echo`, with a `content-length`
/// if given. Fields are literals without indexing, named from the static
/// table where it has them.
fn request_block(content_length: Option<usize>) -> Vec<u8> {
    let mut b = vec![0x83, 0x86]; // :method POST, :scheme http
    b.push(0x04); // :path
    literal(&mut b, "/t.Svc/Echo");
    b.push(0x01); // :authority
    literal(&mut b, "localhost");
    b.extend([0x0f, 0x10]); // content-type (31)
    literal(&mut b, "application/grpc");
    b.push(0x00);
    literal(&mut b, "te");
    literal(&mut b, "trailers");
    if let Some(len) = content_length {
        b.extend([0x0f, 0x0d]); // content-length (28)
        literal(&mut b, &len.to_string());
    }
    b
}

/// The error code of the next RST_STREAM on `stream`; fails on a response
/// HEADERS or DATA on it first, or on a GOAWAY.
async fn reset_code(io: &mut (impl AsyncRead + Unpin), stream: u32) -> u32 {
    loop {
        let (kind, _, on, payload) = read_frame(io).await.expect("a RST_STREAM");
        match kind {
            RST_STREAM if on == stream => {
                return u32::from_be_bytes(payload[..4].try_into().unwrap());
            }
            HEADERS | DATA if on == stream => panic!("stream {stream} answered, not reset"),
            GOAWAY => panic!("connection closed: {payload:?}"),
            _ => {}
        }
    }
}

/// The stream error doesn't take the connection down: a call on another
/// stream still gets its answer.
async fn still_serves(io: &mut (impl AsyncRead + AsyncWrite + Unpin), stream: u32) {
    send(
        io,
        &frame(HEADERS, END_HEADERS, stream, &request_block(None)),
    )
    .await;
    send(
        io,
        &frame(DATA, END_STREAM, stream, &framed_msg(&Num { value: 7 })),
    )
    .await;
    loop {
        let (kind, _, on, payload) = read_frame(io).await.expect("an answer");
        match kind {
            HEADERS if on == stream => return,
            GOAWAY => panic!("connection closed: {payload:?}"),
            _ => {}
        }
    }
}

/// RFC 9113 §6.9.1: a WINDOW_UPDATE that takes a stream's send window past
/// 2^31-1 resets that stream with FLOW_CONTROL_ERROR (h2spec 6.9.1/3).
#[test]
fn a_stream_window_over_the_maximum_resets_the_stream() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut io = raw_client(server.addr, &[(INITIAL_WINDOW_SIZE, 1)]).await;
        // The request stays open: the call waits for its message.
        send(
            &mut io,
            &frame(HEADERS, END_HEADERS, 1, &request_block(None)),
        )
        .await;
        let increment = 0x7fff_ffffu32.to_be_bytes();
        let mut updates = frame(WINDOW_UPDATE, 0, 1, &increment);
        updates.extend(frame(WINDOW_UPDATE, 0, 1, &increment));
        send(&mut io, &updates).await;
        assert_eq!(reset_code(&mut io, 1).await, FLOW_CONTROL_ERROR);
        still_serves(&mut io, 3).await;
        drop(io);
        server.shutdown().await;
    });
}

/// RFC 9113 §8.1.1: a request whose DATA doesn't add up to its
/// `content-length` is malformed: a stream error of type PROTOCOL_ERROR
/// (h2spec 8.1.2.6), whether the DATA falls short or runs over.
#[test]
fn a_content_length_the_data_does_not_match_resets_the_stream() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut io = raw_client(server.addr, &[]).await;
        let message = framed_msg(&Num { value: 1 });
        for (stream, declared) in [(1, message.len() + 4), (3, message.len() - 1)] {
            let block = request_block(Some(declared));
            send(&mut io, &frame(HEADERS, END_HEADERS, stream, &block)).await;
            send(&mut io, &frame(DATA, END_STREAM, stream, &message)).await;
            assert_eq!(reset_code(&mut io, stream).await, PROTOCOL_ERROR);
        }
        still_serves(&mut io, 5).await;
        drop(io);
        server.shutdown().await;
    });
}

// h2spec's own requests: not gRPC calls, so the server refuses them, but
// only after a pause (gRPC C++'s tarpit). A bad frame the client sends on
// the stream meanwhile gets the stream error RFC 9113 requires, from HTTP/2,
// rather than the refusal.

const RST_STREAM_CANCEL: u32 = 0x8;
const STREAM_CLOSED: u32 = 0x5;

/// h2spec's request head: `GET /` with no content type, so not gRPC.
fn probe_block(method: &str) -> Vec<u8> {
    let mut b = vec![if method == "POST" { 0x83 } else { 0x82 }, 0x86, 0x84]; // :method, :scheme http, :path /
    b.push(0x01); // :authority
    literal(&mut b, "localhost");
    b
}

/// The probe is refused anyway once the pause is over, trailers-only, and
/// no sooner than gRPC C++'s shortest tarpit.
#[test]
fn a_request_that_is_not_grpc_is_refused_after_a_pause() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut io = raw_client(server.addr, &[]).await;
        let sent = rt::now();
        let block = probe_block("GET");
        send(
            &mut io,
            &frame(HEADERS, END_HEADERS | END_STREAM, 1, &block),
        )
        .await;
        loop {
            let (kind, flags, on, payload) = read_frame(&mut io).await.expect("the refusal");
            match kind {
                HEADERS if on == 1 => {
                    assert_eq!(flags & END_STREAM, END_STREAM, "trailers-only");
                    break;
                }
                GOAWAY => panic!("connection closed: {payload:?}"),
                _ => {}
            }
        }
        assert!(rt::now() - sent >= std::time::Duration::from_millis(100));
        still_serves(&mut io, 3).await;
        drop(io);
        server.shutdown().await;
    });
}

/// RFC 9113 §5.1: HEADERS on a stream the client reset is a stream error of
/// type STREAM_CLOSED, which §5.4 lets an endpoint treat as a connection
/// error (h2spec http2/5.1/9 accepts either). The stream is never answered.
/// h2 closes the connection with PROTOCOL_ERROR rather than resetting the
/// stream with STREAM_CLOSED (#156), so either is accepted here.
#[test]
fn headers_after_rst_stream_is_stream_closed() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut io = raw_client(server.addr, &[]).await;
        let block = probe_block("GET");
        let mut frames = frame(HEADERS, END_HEADERS, 1, &block);
        frames.extend(frame(RST_STREAM, 0, 1, &RST_STREAM_CANCEL.to_be_bytes()));
        frames.extend(frame(HEADERS, END_HEADERS | END_STREAM, 1, &block));
        send(&mut io, &frames).await;
        let answered = rt::timeout(std::time::Duration::from_secs(10), async {
            let mut went_away = false;
            while let Some((kind, _, on, payload)) = read_frame(&mut io).await {
                match kind {
                    RST_STREAM if on == 1 && !went_away => {
                        let code = u32::from_be_bytes(payload[..4].try_into().unwrap());
                        assert_eq!(code, STREAM_CLOSED);
                        // A stream error: the connection still serves.
                        still_serves(&mut io, 3).await;
                        return;
                    }
                    HEADERS | DATA if on == 1 => panic!("stream 1 answered after its reset"),
                    // A connection error: the connection must close next.
                    GOAWAY => went_away = true,
                    _ => {}
                }
            }
        })
        .await;
        assert!(
            answered.is_ok(),
            "neither a STREAM_CLOSED reset nor a closed connection"
        );
        drop(io);
        server.shutdown().await;
    });
}

/// RFC 9113 §8.1.2.1: a pseudo-header in trailers makes the request
/// malformed, a stream error of type PROTOCOL_ERROR (h2spec
/// http2/8.1.2.1/3).
#[test]
fn a_pseudo_header_in_trailers_resets_the_stream() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut io = raw_client(server.addr, &[]).await;
        let mut frames = frame(HEADERS, END_HEADERS, 1, &probe_block("POST"));
        frames.extend(frame(DATA, 0, 1, b"test"));
        frames.extend(frame(HEADERS, END_HEADERS, 1, &[0x83])); // :method POST
        send(&mut io, &frames).await;
        assert_eq!(reset_code(&mut io, 1).await, PROTOCOL_ERROR);
        still_serves(&mut io, 3).await;
        drop(io);
        server.shutdown().await;
    });
}

/// RFC 9113 §8.1.1: DATA that doesn't add up to the `content-length` makes
/// even a request the server would refuse malformed: PROTOCOL_ERROR (h2spec
/// http2/8.1.2.6/1).
#[test]
fn a_content_length_mismatch_resets_a_request_that_is_not_grpc() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut io = raw_client(server.addr, &[]).await;
        let mut block = probe_block("POST");
        block.extend([0x0f, 0x0d]); // content-length (28)
        literal(&mut block, "1");
        let mut frames = frame(HEADERS, END_HEADERS, 1, &block);
        frames.extend(frame(DATA, END_STREAM, 1, b"test"));
        send(&mut io, &frames).await;
        assert_eq!(reset_code(&mut io, 1).await, PROTOCOL_ERROR);
        still_serves(&mut io, 3).await;
        drop(io);
        server.shutdown().await;
    });
}

/// The warnings `events` holds. The capture is the test thread's, which
/// runs the server too, so they are this test's.
fn warnings(events: &crate::events::Events) -> Vec<String> {
    let lines = events.lines().into_iter();
    lines
        .filter(|line| line.starts_with("level=WARN"))
        .collect()
}

/// RFC 9113 §6.4: RST_STREAM on an idle stream is a connection error of
/// type PROTOCOL_ERROR. The server's GOAWAY carries no reason, so the
/// server says why in one warning naming the client (#244).
#[test]
fn a_protocol_error_that_ends_a_connection_is_a_warning() {
    let ((), events) = crate::events::capture(|events| {
        let events = events.clone();
        rt::test(move || {
            let events = events.clone();
            async move {
                let server = start(Svc, Server::builder()).await;
                let mut io = raw_client(server.addr, &[]).await;
                let cancel = RST_STREAM_CANCEL.to_be_bytes();
                send(&mut io, &frame(RST_STREAM, 0, 5, &cancel)).await;
                let code = loop {
                    let (kind, _, _, payload) = read_frame(&mut io).await.expect("a GOAWAY");
                    if kind == GOAWAY {
                        break u32::from_be_bytes(payload[4..8].try_into().unwrap());
                    }
                };
                assert_eq!(code, PROTOCOL_ERROR);
                // The connection closes after its GOAWAY.
                while read_frame(&mut io).await.is_some() {}
                drop(io);
                events.until_logged(&["level=WARN"]).await;
                server.shutdown().await;
            }
        })
    });
    let warnings = warnings(&events);
    assert_eq!(warnings.len(), 1, "{:?}", events.lines());
    for part in [
        "peer=127.0.0.1:",
        "PROTOCOL_ERROR",
        "connection error detected",
    ] {
        assert!(warnings[0].contains(part), "{part} in {warnings:?}");
    }
}

/// A client that just goes away leaves no warning.
#[test]
fn a_client_that_goes_away_is_no_warning() {
    let ((), events) = crate::events::capture(|events| {
        let events = events.clone();
        rt::test(move || {
            let events = events.clone();
            async move {
                let server = start(Svc, Server::builder()).await;
                let mut io = raw_client(server.addr, &[]).await;
                still_serves(&mut io, 1).await;
                drop(io);
                // The server sees the client go before it stops.
                events.until_logged(&["connection closed"]).await;
                server.shutdown().await;
            }
        })
    });
    assert!(
        events.logged(&["connection closed"]),
        "{:?}",
        events.lines()
    );
    assert_eq!(warnings(&events), Vec::<String>::new());
}

mod reset_race;
