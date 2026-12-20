//! HTTP/2 limits on both sides: the metadata (header list) limits, the
//! HPACK table sizes and the frame size, what each side announces and what
//! happens over each. Runs on compio and on compio-sim.

use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;

use bytes::Bytes;
use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
    #[prost(bytes = "vec", tag = "2")]
    pad: Vec<u8>,
}

type Codec = ProstCodec<Num, Num>;

/// Answers `/t.Svc/Echo` with an `x-big` response header and an `x-big-t`
/// trailer as long as the request's `x-header-len` and `x-trailer-len` say.
#[derive(Clone, Default)]
struct Svc {
    calls: Rc<Cell<usize>>,
}

impl NamedService for Svc {
    const NAME: &'static str = "t.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        self.calls.set(self.calls.get() + 1);
        Grpc::new(Codec::default())
            .unary(call, |req| async move {
                let len = |key: &str| -> usize {
                    req.metadata()
                        .get(key)
                        .and_then(|v| v.to_str().ok()?.parse().ok())
                        .unwrap_or(0)
                };
                let (header, trailer) = (len("x-header-len"), len("x-trailer-len"));
                let mut resp = Response::new(req.into_inner());
                if header > 0 {
                    resp.metadata_mut().insert("x-big", value(header));
                }
                if trailer > 0 {
                    let mut trailers = MetadataMap::new();
                    trailers.insert("x-big-t", value(trailer));
                    resp.set_trailers(trailers);
                }
                Ok(resp)
            })
            .await
    }
}

fn value(len: usize) -> MetadataValue<grpc_compio::metadata::Ascii> {
    "v".repeat(len).parse().unwrap()
}

const ECHO: &str = "/t.Svc/Echo";

fn client(endpoint: Endpoint) -> Client<Channel> {
    Client::new(endpoint.connect_lazy())
}

/// A client on a connection that is up: the server has spoken, so its
/// SETTINGS are in before the first call goes out. HTTP/2 lets a client
/// send before them, with the protocol's defaults, so tests of what the
/// SETTINGS change dial this way.
async fn connected(endpoint: Endpoint) -> Client<Channel> {
    Client::new(endpoint.connect().await.unwrap())
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

/// A unary call whose request carries `pad` bytes of `x-pad` metadata and
/// asks for `header` and `trailer` bytes back.
async fn echo(
    c: &Client<Channel>,
    pad: usize,
    header: usize,
    trailer: usize,
) -> Result<(), Status> {
    let mut req = Request::new(Num {
        value: 1,
        pad: Vec::new(),
    });
    if pad > 0 {
        req.metadata_mut().insert("x-pad", value(pad));
    }
    req.metadata_mut()
        .insert("x-header-len", header.to_string().parse().unwrap());
    req.metadata_mut()
        .insert("x-trailer-len", trailer.to_string().parse().unwrap());
    c.unary(req, ECHO, Codec::default()).await.map(drop)
}

/// The same over a raw h2 client: its HTTP status and gRPC code.
async fn raw_echo(h2: &mut h2::client::SendRequest<Bytes>, pad: usize) -> (u16, Option<Code>) {
    let pad = "v".repeat(pad);
    let mut extra = vec![("x-header-len", "0"), ("x-trailer-len", "0")];
    if !pad.is_empty() {
        extra.push(("x-pad", &pad));
    }
    let mut send = h2.clone().ready().await.unwrap();
    let (response, mut body) = send.send_request(request(ECHO, &extra), false).unwrap();
    // A refused request may be reset as it is answered: only the answer's
    // head counts then.
    let _ = body.send_data(
        framed_msg(&Num {
            value: 1,
            pad: Vec::new(),
        }),
        true,
    );
    let response = response.await.unwrap();
    let status = response.status().as_u16();
    let (head, mut body) = response.into_parts();
    while let Some(Ok(chunk)) = body.data().await {
        let _ = body.flow_control().release_capacity(chunk.len());
    }
    let trailers = body.trailers().await.ok().flatten();
    let code =
        Status::from_header_map(trailers.as_ref().unwrap_or(&head.headers)).map(|s| s.code());
    (status, code)
}

// HTTP/2 framing, by hand.

/// Writes `bytes` and flushes them: the runtime's streams hold writes until
/// flushed.
async fn send(io: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) {
    send_ok(io, bytes).await.unwrap();
}

async fn send_ok(io: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> std::io::Result<()> {
    io.write_all(bytes).await?;
    io.flush().await
}

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const SETTINGS: u8 = 0x4;
const PING: u8 = 0x6;
const GOAWAY: u8 = 0x7;
const ACK: u8 = 0x1;
const END_STREAM: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const HEADER_TABLE_SIZE: u16 = 0x1;
const MAX_FRAME_SIZE: u16 = 0x5;
const MAX_HEADER_LIST_SIZE: u16 = 0x6;
const FRAME_SIZE_ERROR: u32 = 0x6;
/// What h2 closes a connection with when a header block doesn't decode,
/// a table too big for it among the reasons.
const PROTOCOL_ERROR: u32 = 0x1;

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_be_bytes();
    let mut out = vec![len[1], len[2], len[3], kind, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn settings(entries: &[(u16, u32)]) -> Vec<u8> {
    let mut payload = Vec::new();
    for (id, value) in entries {
        payload.extend_from_slice(&id.to_be_bytes());
        payload.extend_from_slice(&value.to_be_bytes());
    }
    frame(SETTINGS, 0, 0, &payload)
}

struct Frame {
    kind: u8,
    flags: u8,
    stream: u32,
    payload: Vec<u8>,
}

async fn read_frame(io: &mut (impl AsyncRead + Unpin)) -> Option<Frame> {
    let mut head = [0u8; 9];
    io.read_exact(&mut head).await.ok()?;
    let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
    let mut payload = vec![0u8; len];
    io.read_exact(&mut payload).await.ok()?;
    Some(Frame {
        kind: head[3],
        flags: head[4],
        stream: u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff,
        payload,
    })
}

fn entries(payload: &[u8]) -> Vec<(u16, u32)> {
    payload
        .chunks(6)
        .map(|e| {
            (
                u16::from_be_bytes([e[0], e[1]]),
                u32::from_be_bytes([e[2], e[3], e[4], e[5]]),
            )
        })
        .collect()
}

fn setting(entries: &[(u16, u32)], id: u16) -> Option<u32> {
    entries
        .iter()
        .rev()
        .find(|(i, _)| *i == id)
        .map(|(_, v)| *v)
}

/// Reads frames until one of `kind` (not an ACK).
async fn until(io: &mut (impl AsyncRead + Unpin), kind: u8) -> Option<Frame> {
    loop {
        let frame = read_frame(io).await?;
        if frame.kind == kind && (kind != SETTINGS || frame.flags & ACK == 0) {
            return Some(frame);
        }
    }
}

/// A raw HTTP/2 client: connects to `addr`, sends the preface and empty
/// SETTINGS, and gives back the server's SETTINGS, ACKed.
async fn raw_client(addr: SocketAddr) -> (rt::TcpStream, Vec<(u16, u32)>) {
    let mut io = rt::TcpStream::connect(addr).await.unwrap();
    let mut hello = PREFACE.to_vec();
    hello.extend(settings(&[]));
    send(&mut io, &hello).await;
    let theirs = until(&mut io, SETTINGS)
        .await
        .expect("the server's SETTINGS");
    send(&mut io, &frame(SETTINGS, ACK, 0, &[])).await;
    (io, entries(&theirs.payload))
}

/// The GOAWAY error code the peer on `io` sends next; `None` if it closes
/// without one.
async fn goaway_code(io: &mut (impl AsyncRead + Unpin)) -> Option<u32> {
    let frame = until(io, GOAWAY).await?;
    let p = &frame.payload;
    Some(u32::from_be_bytes([p[4], p[5], p[6], p[7]]))
}

/// Asserts that the peer on `io` closes the connection over `code`: with a
/// GOAWAY carrying it, or by ending the connection before we read one. A
/// peer that closes with bytes of ours unread resets the connection, and
/// the reset can discard its GOAWAY before we read it (#151). A GOAWAY with
/// another code fails.
async fn assert_closed_over(io: &mut (impl AsyncRead + Unpin), code: u32) {
    let got = goaway_code(io).await;
    assert!(
        got.is_none() || got == Some(code),
        "GOAWAY {got:?}, not {code}"
    );
}

/// A raw HTTP/2 server for one connection: gives back the client's
/// SETTINGS, after sending empty SETTINGS of its own and an ACK.
///
/// A connection that ends (EOF or a reset) before its preface and SETTINGS
/// is skipped, and the next one taken. On compio a client may connect and
/// go at once: a channel of another test that dials a port freed and bound
/// again here, and is dropped when its test ends (#151).
async fn raw_server() -> (SocketAddr, rt::JoinHandle<(rt::TcpStream, Vec<(u16, u32)>)>) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = rt::spawn(async move {
        loop {
            let (mut io, _) = listener.accept().await.unwrap();
            if let Some(theirs) = raw_handshake(&mut io).await {
                return (io, theirs);
            }
        }
    });
    (addr, accepted)
}

/// The server side of the HTTP/2 handshake on `io`: the client's SETTINGS,
/// or `None` if the connection ends first.
async fn raw_handshake(io: &mut rt::TcpStream) -> Option<Vec<(u16, u32)>> {
    let mut preface = [0u8; 24];
    io.read_exact(&mut preface).await.ok()?;
    assert_eq!(&preface[..], PREFACE);
    let theirs = until(io, SETTINGS).await?;
    let mut hello = settings(&[]);
    hello.extend(frame(SETTINGS, ACK, 0, &[]));
    send_ok(io, &hello).await.ok()?;
    Some(entries(&theirs.payload))
}

/// An h2 server on one connection to `listener`, whose every request gets
/// `answer`. As [`raw_server`], it skips connections that end before the
/// handshake does.
async fn h2_server(answer: impl Fn(&mut h2::server::SendResponse<Bytes>) + 'static) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        let mut conn = loop {
            let (io, _) = listener.accept().await.unwrap();
            if let Ok(conn) = h2::server::handshake(io).await {
                break conn;
            }
        };
        while let Some(Ok((_request, mut respond))) = conn.accept().await {
            answer(&mut respond);
        }
    })
    .detach();
    addr
}

/// A gRPC response with a message and `trailers` (plus `grpc-status: 0`).
fn answer_with_trailers(respond: &mut h2::server::SendResponse<Bytes>, trailers: http::HeaderMap) {
    let head = http::Response::builder()
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let mut send = respond.send_response(head, false).unwrap();
    send.send_data(
        framed_msg(&Num {
            value: 1,
            pad: Vec::new(),
        }),
        false,
    )
    .unwrap();
    let mut trailers = trailers;
    trailers.insert("grpc-status", "0".parse().unwrap());
    send.send_trailers(trailers).unwrap();
}

/// Of `n` tries, how many `ok` and how many failed `RESOURCE_EXHAUSTED`.
fn tally(results: &[Result<(), Code>]) -> (usize, usize) {
    let ok = results.iter().filter(|r| r.is_ok()).count();
    let exhausted = results
        .iter()
        .filter(|r| **r == Err(Code::ResourceExhausted))
        .count();
    assert_eq!(ok + exhausted, results.len(), "{results:?}");
    (ok, exhausted)
}

// What each side announces.

#[test]
fn the_server_announces_16_kib_of_metadata_by_default() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(16 * 1024));
        // HTTP/2's own defaults go unsaid.
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), None);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), None);
        server.shutdown().await;
    });
}

#[test]
fn the_server_announces_its_limits_as_set() {
    rt::test(|| async {
        let builder = Server::builder()
            .http2_max_header_list_size(4096)
            .http2_header_table_size(1024)
            .max_frame_size(32 * 1024);
        let server = start(Svc::default(), builder).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(4096));
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), Some(1024));
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some(32 * 1024));
        server.shutdown().await;
    });
}

#[test]
fn a_frame_size_outside_http2s_range_is_moved_into_it() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder().max_frame_size(1)).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some(16 * 1024));
        server.shutdown().await;
        let server = start(Svc::default(), Server::builder().max_frame_size(u32::MAX)).await;
        let (io, theirs) = raw_client(server.addr).await;
        drop(io);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some((1 << 24) - 1));
        server.shutdown().await;
    });
}

#[test]
fn the_channel_announces_its_limits() {
    rt::test(|| async {
        let (addr, accepted) = raw_server().await;
        let c = client(endpoint(addr));
        rt::spawn(async move {
            let _ = echo(&c, 0, 0, 0).await;
        })
        .detach();
        let (_io, theirs) = accepted.await.unwrap();
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(16 * 1024));
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), None);
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), None);

        let (addr, accepted) = raw_server().await;
        let c = client(
            endpoint(addr)
                .http2_max_header_list_size(4096)
                .http2_header_table_size(1024)
                .max_frame_size(32 * 1024),
        );
        rt::spawn(async move {
            let _ = echo(&c, 0, 0, 0).await;
        })
        .detach();
        let (_io, theirs) = accepted.await.unwrap();
        assert_eq!(setting(&theirs, MAX_HEADER_LIST_SIZE), Some(4096));
        assert_eq!(setting(&theirs, HEADER_TABLE_SIZE), Some(1024));
        assert_eq!(setting(&theirs, MAX_FRAME_SIZE), Some(32 * 1024));
    });
}

// The frame size.

/// A frame of an unknown type, which HTTP/2 says to ignore, `len` long.
fn unknown_frame(len: usize) -> Vec<u8> {
    frame(0xfa, 0, 0, &vec![0u8; len])
}

#[test]
fn the_server_drops_a_client_that_sends_a_frame_over_its_size() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let (mut io, _) = raw_client(server.addr).await;
        send(&mut io, &unknown_frame(20_000)).await;
        // It closes with the frame's payload unread.
        assert_closed_over(&mut io, FRAME_SIZE_ERROR).await;
        drop(io);
        server.shutdown().await;
    });
}

#[test]
fn the_server_takes_frames_up_to_its_max_frame_size() {
    rt::test(|| async {
        let builder = Server::builder().max_frame_size(32 * 1024);
        let server = start(Svc::default(), builder).await;
        let (mut io, _) = raw_client(server.addr).await;
        let mut bytes = unknown_frame(20_000);
        bytes.extend(frame(PING, 0, 0, b"12345678"));
        send(&mut io, &bytes).await;
        let pong = until(&mut io, PING).await.expect("the PING's answer");
        assert_eq!((pong.flags, &pong.payload[..]), (ACK, &b"12345678"[..]));
        drop(io);
        server.shutdown().await;
    });
}

#[test]
fn the_channel_drops_a_server_that_sends_a_frame_over_its_size() {
    rt::test(|| async {
        for (max, dropped) in [(None, true), (Some(32 * 1024), false)] {
            let (addr, accepted) = raw_server().await;
            let c = client(endpoint(addr).max_frame_size(max));
            let calling = rt::spawn(async move { echo(&c, 0, 0, 0).await });
            let (mut io, _) = accepted.await.unwrap();
            // The request, then a big frame and a PING.
            until(&mut io, HEADERS).await.expect("the request");
            let mut bytes = unknown_frame(20_000);
            bytes.extend(frame(PING, 0, 0, b"12345678"));
            send(&mut io, &bytes).await;
            if dropped {
                // It may close with our PING unread.
                assert_closed_over(&mut io, FRAME_SIZE_ERROR).await;
                let status = calling.await.unwrap().unwrap_err();
                assert_eq!(status.code(), Code::Unavailable, "{status:?}");
            } else {
                let pong = until(&mut io, PING).await.expect("the PING's answer");
                assert_eq!(pong.flags, ACK);
            }
        }
    });
}

// Metadata the server receives.

#[test]
fn the_server_takes_metadata_under_the_soft_limit() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        for _ in 0..16 {
            assert_eq!(raw_echo(&mut h2, 7 * 1024).await, (200, Some(Code::Ok)));
        }
        server.shutdown().await;
    });
}

#[test]
fn the_server_refuses_metadata_over_the_hard_limit() {
    rt::test(|| async {
        let svc = Svc::default();
        let server = start(svc.clone(), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        // Refused before any handler, as gRPC C++ does.
        assert_eq!(
            raw_echo(&mut h2, 20 * 1024).await,
            (200, Some(Code::ResourceExhausted))
        );
        // Past four times the limit, h2 answers itself: HTTP 431.
        assert_eq!(raw_echo(&mut h2, 80 * 1024).await, (431, None));
        assert_eq!(svc.calls.get(), 0);
        // The connection goes on.
        assert_eq!(raw_echo(&mut h2, 10).await, (200, Some(Code::Ok)));
        server.shutdown().await;
    });
}

#[test]
fn the_server_refuses_some_calls_between_the_limits() {
    rt::test(|| async {
        let svc = Svc::default();
        let builder = Server::builder()
            .http2_soft_max_header_list_size(1000)
            .http2_max_header_list_size(3000);
        let server = start(svc.clone(), builder).await;
        let mut h2 = connect(server.addr).await;
        let mut results = Vec::new();
        for _ in 0..64 {
            // About halfway between the limits.
            let (http, code) = raw_echo(&mut h2, 1800).await;
            assert_eq!(http, 200);
            results.push(match code.unwrap() {
                Code::Ok => Ok(()),
                code => Err(code),
            });
        }
        let (ok, refused) = tally(&results);
        assert!(ok > 0 && refused > 0, "{ok} passed, {refused} refused");
        // A refused call never reached its handler.
        assert_eq!(svc.calls.get(), ok);
        server.shutdown().await;
    });
}

// Metadata the channel sends.

#[test]
fn request_metadata_over_the_servers_limit_fails_before_it_goes() {
    rt::test(|| async {
        let svc = Svc::default();
        let builder = Server::builder().http2_max_header_list_size(4096);
        let server = start(svc.clone(), builder).await;
        let c = connected(endpoint(server.addr)).await;
        let status = echo(&c, 5000, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            status.message().starts_with("request metadata of ")
                && status
                    .message()
                    .ends_with("exceeds the peer's limit of 4096 bytes"),
            "{status:?}"
        );
        assert_eq!(svc.calls.get(), 0);
        // The connection is fine for the next call.
        echo(&c, 100, 0, 0).await.unwrap();
        assert_eq!(svc.calls.get(), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_431_ends_the_call_unknown_saying_why() {
    rt::test(|| async {
        let addr = h2_server(|respond| {
            let head = http::Response::builder().status(431).body(()).unwrap();
            let _ = respond.send_response(head, true);
        })
        .await;
        let c = client(endpoint(addr));
        let status = echo(&c, 0, 0, 0).await.unwrap_err();
        // gRPC's HTTP-to-gRPC mapping has no row for 431.
        assert_eq!(status.code(), Code::Unknown);
        assert!(
            status
                .message()
                .contains("431 Request Header Fields Too Large (the request metadata is bigger than the server takes)"),
            "{status:?}"
        );
    });
}

// Metadata the server sends.

#[test]
fn response_metadata_over_the_clients_limit_fails_the_call_on_the_server() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let io = rt::TcpStream::connect(server.addr).await.unwrap();
        let (mut h2, conn) = h2::client::Builder::new()
            .max_header_list_size(2048)
            .handshake(io)
            .await
            .unwrap();
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let ask = |header: &'static str, trailer: &'static str| {
            request(
                ECHO,
                &[("x-header-len", header), ("x-trailer-len", trailer)],
            )
        };
        let body = framed_msg(&Num {
            value: 1,
            pad: Vec::new(),
        });
        // Too big a header: the call ends Trailers-Only, with why.
        let a = call(&mut h2, ask("3000", "0"), body.clone()).await;
        assert!(a.trailers.is_none());
        assert_eq!(a.code(), Code::ResourceExhausted);
        assert!(a.headers.get("x-big").is_none());
        assert!(a.status().message().starts_with("response metadata of "));
        // Too big a trailer: the message went, then the trailers say why.
        let a = call(&mut h2, ask("0", "3000"), body.clone()).await;
        assert_eq!(a.messages().len(), 1);
        assert_eq!(a.code(), Code::ResourceExhausted);
        assert!(a.grpc().get("x-big-t").is_none());
        assert!(a.status().message().starts_with("response trailers of "));
        // Within the limit, all goes out.
        let a = call(&mut h2, ask("1000", "1000"), body).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.headers.get("x-big").unwrap().len(), 1000);
        server.shutdown().await;
    });
}

#[test]
fn the_channels_limit_reaches_the_server() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(endpoint(server.addr).http2_max_header_list_size(2048));
        for (header, trailer) in [(3000, 0), (0, 3000)] {
            let status = echo(&c, 0, header, trailer).await.unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
            assert!(
                status.message().contains("peer's limit of 2048"),
                "{status:?}"
            );
        }
        echo(&c, 0, 1000, 1000).await.unwrap();
        server.shutdown().await;
    });
}

// Metadata the channel receives.

fn big_trailer(len: usize) -> http::HeaderMap {
    let mut trailers = http::HeaderMap::new();
    trailers.insert("x-big-t", "v".repeat(len).parse().unwrap());
    trailers
}

#[test]
fn trailers_over_the_channels_hard_limit_fail_the_call() {
    rt::test(|| async {
        // An h2 server checks nothing it sends.
        let addr = h2_server(|respond| answer_with_trailers(respond, big_trailer(20 * 1024))).await;
        let c = client(endpoint(addr));
        let status = echo(&c, 0, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            status.message().starts_with("response trailers of ")
                && status
                    .message()
                    .ends_with("exceeds the hard limit of 16384 bytes"),
            "{status:?}"
        );
    });
}

#[test]
fn response_headers_over_the_channels_hard_limit_fail_the_call() {
    rt::test(|| async {
        let addr = h2_server(|respond| {
            let head = http::Response::builder()
                .header("content-type", "application/grpc")
                .header("x-big", "v".repeat(20 * 1024))
                .body(())
                .unwrap();
            let _ = respond.send_response(head, false);
        })
        .await;
        let c = client(endpoint(addr));
        let status = echo(&c, 0, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            status.message().starts_with("response metadata of ")
                && status
                    .message()
                    .ends_with("exceeds the hard limit of 16384 bytes"),
            "{status:?}"
        );
    });
}

#[test]
fn the_channel_refuses_some_responses_between_the_limits() {
    rt::test(|| async {
        let addr = h2_server(|respond| answer_with_trailers(respond, big_trailer(1900))).await;
        let c = client(
            endpoint(addr)
                .http2_soft_max_header_list_size(1000)
                .http2_max_header_list_size(3000),
        );
        let mut results = Vec::new();
        for _ in 0..64 {
            results.push(echo(&c, 0, 0, 0).await.map_err(|s| s.code()));
        }
        let (ok, refused) = tally(&results);
        assert!(ok > 0 && refused > 0, "{ok} passed, {refused} refused");
    });
}

// HPACK tables.

/// A request header block that first moves the HPACK table to 4096 bytes,
/// then names `:method POST`, `:scheme http` and `:path /` from the static
/// table.
fn headers_resizing_to_4096() -> Vec<u8> {
    frame(
        HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &[0x3f, 0xe1, 0x1f, 0x83, 0x86, 0x84],
    )
}

#[test]
fn the_server_holds_clients_to_its_header_table_size() {
    rt::test(|| async {
        for (size, refused) in [(None, false), (Some(1024), true)] {
            let builder = Server::builder().http2_header_table_size(size);
            let server = start(Svc::default(), builder).await;
            let (mut io, _) = raw_client(server.addr).await;
            send(&mut io, &headers_resizing_to_4096()).await;
            if refused {
                assert_eq!(goaway_code(&mut io).await, Some(PROTOCOL_ERROR));
            } else {
                // Answered, whatever the answer.
                let answer = until(&mut io, HEADERS).await.expect("an answer");
                assert_eq!(answer.stream, 1);
            }
            drop(io);
            server.shutdown().await;
        }
    });
}

#[test]
fn the_channel_holds_the_server_to_its_header_table_size() {
    rt::test(|| async {
        let (addr, accepted) = raw_server().await;
        let c = client(endpoint(addr).http2_header_table_size(1024));
        let calling = rt::spawn(async move { echo(&c, 0, 0, 0).await });
        let (mut io, _) = accepted.await.unwrap();
        until(&mut io, HEADERS).await.expect("the request");
        // A response block that grows the table past what the channel
        // allows, then `:status 200`.
        let block = [0x3f, 0xe1, 0x1f, 0x88];
        send(&mut io, &frame(HEADERS, END_HEADERS, 1, &block)).await;
        assert_eq!(goaway_code(&mut io).await, Some(PROTOCOL_ERROR));
        assert!(calling.await.unwrap().is_err());
    });
}

/// Who sent a frame through a [`tap`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Side {
    Client,
    Server,
}

/// The frames seen through a tap: who sent each, its type and length.
type Seen = Rc<RefCell<Vec<(Side, u8, usize)>>>;

/// A relay to `target` that notes every frame passing it.
async fn tap(target: SocketAddr) -> (SocketAddr, Seen) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Seen::default();
    let log = seen.clone();
    rt::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let server = rt::TcpStream::connect(target).await.unwrap();
        let (client_read, client_write) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        rt::spawn(pipe(client_read, server_write, Side::Client, log.clone())).detach();
        rt::spawn(pipe(server_read, client_write, Side::Server, log)).detach();
    })
    .detach();
    (addr, seen)
}

async fn pipe(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    who: Side,
    seen: Seen,
) {
    if who == Side::Client {
        let mut preface = [0u8; 24];
        if from.read_exact(&mut preface).await.is_err() || send_ok(&mut to, &preface).await.is_err()
        {
            return;
        }
    }
    while let Some(frame) = read_frame(&mut from).await {
        seen.borrow_mut()
            .push((who, frame.kind, frame.payload.len()));
        let bytes = self::frame(frame.kind, frame.flags, frame.stream, &frame.payload);
        if send_ok(&mut to, &bytes).await.is_err() {
            return;
        }
    }
    let _ = to.shutdown().await;
}

/// The lengths of the HEADERS frames `who` sent.
fn header_blocks(seen: &Seen, who: Side) -> Vec<usize> {
    seen.borrow()
        .iter()
        .filter(|(from, kind, _)| *from == who && *kind == HEADERS)
        .map(|(_, _, len)| *len)
        .collect()
}

#[test]
fn the_servers_encoder_table_can_be_capped() {
    rt::test(|| async {
        for (cap, indexes) in [(None, true), (Some(0), false)] {
            let builder = Server::builder().http2_encoder_header_table_size(cap);
            let server = start(Svc::default(), builder).await;
            let (addr, seen) = tap(server.addr).await;
            let c = client(endpoint(addr));
            // Two calls with the same 200-byte response header.
            echo(&c, 0, 200, 0).await.unwrap();
            echo(&c, 0, 200, 0).await.unwrap();
            // Headers, then trailers, per call.
            let blocks = header_blocks(&seen, Side::Server);
            assert_eq!(blocks.len(), 4, "{blocks:?}");
            let (first, second) = (blocks[0], blocks[2]);
            if indexes {
                assert!(second + 100 < first, "{blocks:?}");
            } else {
                // The first block also carries the table's new size.
                assert!(first - second <= 1, "{blocks:?}");
            }
            server.shutdown().await;
        }
    });
}

#[test]
fn the_channels_encoder_table_can_be_capped() {
    rt::test(|| async {
        for (cap, indexes) in [(None, true), (Some(0), false)] {
            let server = start(Svc::default(), Server::builder()).await;
            let (addr, seen) = tap(server.addr).await;
            let c = connected(endpoint(addr).http2_encoder_header_table_size(cap)).await;
            // Two calls with the same 200 bytes of request metadata.
            echo(&c, 200, 0, 0).await.unwrap();
            echo(&c, 200, 0, 0).await.unwrap();
            let blocks = header_blocks(&seen, Side::Client);
            assert_eq!(blocks.len(), 2, "{blocks:?}");
            if indexes {
                assert!(blocks[1] + 100 < blocks[0], "{blocks:?}");
            } else {
                // The first block also carries the table's new size.
                assert!(blocks[0] - blocks[1] <= 1, "{blocks:?}");
            }
            server.shutdown().await;
        }
    });
}

#[test]
fn data_frames_grow_to_what_the_peer_allows() {
    rt::test(|| async {
        for (max, large) in [(None, false), (Some(1 << 20), true)] {
            let server = start(Svc::default(), Server::builder().max_frame_size(max)).await;
            let (addr, seen) = tap(server.addr).await;
            let c = client(endpoint(addr).max_frame_size(max));
            // 256 KiB each way.
            let req = Request::new(Num {
                value: 1,
                pad: vec![7; 256 * 1024],
            });
            let echoed = c.unary(req, ECHO, Codec::default()).await.unwrap();
            assert_eq!(echoed.into_inner().pad.len(), 256 * 1024);
            for who in [Side::Client, Side::Server] {
                let largest = seen
                    .borrow()
                    .iter()
                    .filter(|(from, kind, _)| *from == who && *kind == DATA)
                    .map(|(_, _, len)| *len)
                    .max()
                    .unwrap();
                if large {
                    assert!(largest > 16 * 1024, "{who:?}: {largest}");
                } else {
                    assert!(largest <= 16 * 1024, "{who:?}: {largest}");
                }
            }
            server.shutdown().await;
        }
    });
}
