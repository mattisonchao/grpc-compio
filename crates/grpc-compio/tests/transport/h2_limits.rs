//! HTTP/2 limits on both sides: the metadata (header list) limits, the
//! HPACK table sizes and the frame size, what each side announces and what
//! happens over each.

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

mod metadata;
mod settings;
mod tables;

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
