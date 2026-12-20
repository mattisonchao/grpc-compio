//! The client's compression: against grpc-compio's server in each encoding
//! and call kind, and against a raw h2 server that checks or sends each
//! message's compressed flag. Includes the semantics of the four gRPC
//! interop compression cases. Runs on compio and, with
//! `--cfg grpc_compio_sim`, under the deterministic runtime.

#![cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]

use crate::common;

use std::future::Future;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use common::*;
use futures_util::{StreamExt, stream};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{CompressionEncoding, ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};
use prost::Message;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

fn msg(text: &str) -> Msg {
    Msg { text: text.into() }
}

type Codec = ProstCodec<Msg, Msg>;

const ENCODINGS: [CompressionEncoding; 3] = [
    CompressionEncoding::Gzip,
    CompressionEncoding::Deflate,
    CompressionEncoding::Zstd,
];

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

fn gunzip(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(data)
        .read_to_end(&mut out)
        .unwrap();
    out
}

/// `message` after its prefix, with the compressed flag if `compressed`.
fn frame(compressed: bool, message: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_u8(compressed as u8);
    out.put_u32(message.len() as u32);
    out.put_slice(message);
    out.freeze()
}

/// The messages in `data`, with their compressed flags.
fn unframe(mut data: Bytes) -> Vec<(bool, Bytes)> {
    let mut out = Vec::new();
    while !data.is_empty() {
        let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
        out.push((data[0] == 1, data.slice(5..5 + len)));
        data = data.slice(5 + len..);
    }
    out
}

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

async fn collect(mut s: Streaming<Msg>) -> Result<Vec<String>, Status> {
    let mut out = Vec::new();
    while let Some(m) = s.message().await? {
        out.push(m.text);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// grpc-compio's client against its server.

/// Accepts and sends every encoding (`Strict` none), and answers with the
/// request's `grpc-encoding` in `x-request-encoding`.
struct Zip;

impl NamedService for Zip {
    const NAME: &'static str = "test.Zip";
}

fn with_request_encoding<T>(metadata: &grpc_compio::metadata::MetadataMap, resp: &mut Response<T>) {
    if let Some(e) = metadata.get("grpc-encoding") {
        resp.metadata_mut().insert("x-request-encoding", e.clone());
    }
}

impl Service for Zip {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        for e in ENCODINGS {
            grpc = grpc.accept_compressed(e).send_compressed(e);
        }
        match call.path() {
            "/test.Zip/Echo" => {
                grpc.unary(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let mut resp = Response::new(req.into_inner());
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Concat" => {
                grpc.client_streaming(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let all = collect(req.into_inner()).await?.concat();
                    let mut resp = Response::new(msg(&all));
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Split" => {
                grpc.server_streaming(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let words: Vec<Result<Msg, Status>> = req
                        .into_inner()
                        .text
                        .split(' ')
                        .map(|w| Ok(msg(w)))
                        .collect();
                    let mut resp = Response::new(stream::iter(words));
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Upper" => {
                grpc.streaming(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let s = req.into_inner();
                    let mut resp = Response::new(s.map(|m| m.map(|m| msg(&m.text.to_uppercase()))));
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Strict" => {
                Grpc::new(Codec::default())
                    .unary(
                        call,
                        |req| async move { Ok(Response::new(req.into_inner())) },
                    )
                    .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[test]
fn every_encoding_on_every_call_kind() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        for encoding in ENCODINGS {
            let c = client(server.addr)
                .send_compressed(encoding)
                .accept_compressed(encoding);
            let name = encoding.as_str();
            let check = |metadata: &grpc_compio::metadata::MetadataMap| {
                assert_eq!(metadata.get("grpc-encoding").unwrap(), name);
                assert_eq!(metadata.get("x-request-encoding").unwrap(), name);
            };

            // Large enough that compression matters.
            let long = "abc ".repeat(10_000);
            let r = c
                .unary(Request::new(msg(&long)), "/test.Zip/Echo", Codec::default())
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(r.into_inner().text, long);

            let words = stream::iter(["a", "b", "c"].map(msg));
            let r = c
                .client_streaming(Request::new(words), "/test.Zip/Concat", Codec::default())
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(r.into_inner().text, "abc");

            let r = c
                .server_streaming(
                    Request::new(msg("x y z")),
                    "/test.Zip/Split",
                    Codec::default(),
                )
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(collect(r.into_inner()).await.unwrap(), ["x", "y", "z"]);

            let words = stream::iter(["p", "q"].map(msg));
            let r = c
                .streaming(Request::new(words), "/test.Zip/Upper", Codec::default())
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(collect(r.into_inner()).await.unwrap(), ["P", "Q"]);
        }
        server.shutdown().await;
    });
}

#[test]
fn compression_is_off_unless_both_sides_enable_it() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        // The client accepts nothing: the server answers plain.
        let r = client(server.addr)
            .unary(Request::new(msg("hi")), "/test.Zip/Echo", Codec::default())
            .await
            .unwrap();
        assert!(r.metadata().get("grpc-encoding").is_none());
        assert!(r.metadata().get("x-request-encoding").is_none());
        // The server sends nothing on `Strict`: plain, though the client
        // accepts gzip.
        let r = client(server.addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(
                Request::new(msg("hi")),
                "/test.Zip/Strict",
                Codec::default(),
            )
            .await
            .unwrap();
        assert!(r.metadata().get("grpc-encoding").is_none());
        assert_eq!(r.into_inner().text, "hi");
        server.shutdown().await;
    });
}

#[test]
fn server_refuses_an_encoding_it_does_not_accept() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let err = client(server.addr)
            .send_compressed(CompressionEncoding::Zstd)
            .unary(
                Request::new(msg("hi")),
                "/test.Zip/Strict",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(
            err.metadata().get("grpc-accept-encoding").unwrap(),
            "identity"
        );
        server.shutdown().await;
    });
}

#[test]
fn request_compression_bomb_is_resource_exhausted() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        // 16 MiB that compresses to KiBs, over the server's 4 MiB limit.
        let bomb = msg(&"\0".repeat(16 << 20));
        for encoding in ENCODINGS {
            let err = client(server.addr)
                .send_compressed(encoding)
                .unary(
                    Request::new(bomb.clone()),
                    "/test.Zip/Echo",
                    Codec::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::ResourceExhausted, "{encoding}");
        }
        server.shutdown().await;
    });
}

// ---------------------------------------------------------------------------
// A raw h2 server: each request's head and flagged messages go to a handler,
// whose reply is sent as is.

struct Reply {
    headers: Vec<(&'static str, String)>,
    messages: Vec<(bool, Vec<u8>)>,
    status: Code,
    message: String,
}

impl Reply {
    fn ok(messages: Vec<(bool, Vec<u8>)>) -> Reply {
        Reply {
            headers: Vec::new(),
            messages,
            status: Code::Ok,
            message: String::new(),
        }
    }

    fn error(status: Code, message: &str) -> Reply {
        Reply {
            headers: Vec::new(),
            messages: Vec::new(),
            status,
            message: message.into(),
        }
    }

    fn header(mut self, name: &'static str, value: &str) -> Reply {
        self.headers.push((name, value.into()));
        self
    }
}

async fn raw_server<F, Fut>(handler: F) -> SocketAddr
where
    F: Fn(http::request::Parts, Vec<(bool, Bytes)>) -> Fut + 'static,
    Fut: Future<Output = Reply> + 'static,
{
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Rc::new(handler);
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            let handler = handler.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                while let Some(Ok((request, respond))) = conn.accept().await {
                    let handler = handler.clone();
                    rt::spawn(answer(request, respond, handler)).detach();
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

async fn answer<F, Fut>(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    handler: Rc<F>,
) where
    F: Fn(http::request::Parts, Vec<(bool, Bytes)>) -> Fut,
    Fut: Future<Output = Reply>,
{
    let (head, mut body) = request.into_parts();
    let mut data = BytesMut::new();
    while let Some(chunk) = body.data().await {
        let Ok(chunk) = chunk else { return };
        let _ = body.flow_control().release_capacity(chunk.len());
        data.put(chunk);
    }
    let reply = handler(head, unframe(data.freeze())).await;
    let mut response = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc");
    for (name, value) in &reply.headers {
        response = response.header(*name, value);
    }
    let Ok(mut send) = respond.send_response(response.body(()).unwrap(), false) else {
        return;
    };
    for (compressed, m) in reply.messages {
        let _ = send.send_data(frame(compressed, &m), false);
    }
    let mut trailers = http::HeaderMap::new();
    let status = Status::new(reply.status, reply.message);
    status.add_header(&mut trailers).unwrap();
    let _ = send.send_trailers(trailers);
}

#[test]
fn response_stream_mixes_compressed_and_plain_messages() {
    rt::test(|| async {
        let addr = raw_server(|_, _| async {
            Reply::ok(vec![
                (true, gzip(&msg("one").encode_to_vec())),
                (false, msg("two").encode_to_vec()),
                (true, gzip(&msg("three").encode_to_vec())),
            ])
            .header("grpc-encoding", "gzip")
        })
        .await;
        let r = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .server_streaming(Request::new(msg("")), "/test.Raw/Split", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            collect(r.into_inner()).await.unwrap(),
            ["one", "two", "three"]
        );
    });
}

#[test]
fn response_in_an_encoding_not_accepted_is_refused() {
    rt::test(|| async {
        let addr = raw_server(|_, _| async {
            Reply::ok(vec![(true, gzip(&msg("x").encode_to_vec()))]).header("grpc-encoding", "gzip")
        })
        .await;
        // gzip isn't accepted: the response's grpc-encoding is refused.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Zstd)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{err:?}");
        assert!(
            err.metadata().get("grpc-accept-encoding").is_none(),
            "only a server lists what it accepts: {err:?}"
        );
        // An encoding no one knows: the same.
        let addr = raw_server(|_, _| async {
            Reply::ok(vec![(true, b"x".to_vec())]).header("grpc-encoding", "snappy")
        })
        .await;
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{err:?}");
        let addr =
            raw_server(|_, _| async { Reply::ok(vec![(true, gzip(&msg("x").encode_to_vec()))]) })
                .await;
        // A compressed message with no grpc-encoding.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    });
}

#[test]
fn response_compression_bomb_is_resource_exhausted() {
    rt::test(|| async {
        let bomb = gzip(&msg(&"\0".repeat(16 << 20)).encode_to_vec());
        let addr = raw_server(move |_, _| {
            let bomb = bomb.clone();
            async move { Reply::ok(vec![(true, bomb)]).header("grpc-encoding", "gzip") }
        })
        .await;
        // The default limit, 4 MiB.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        // A limit of its own.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .max_decoding_message_size(1 << 20)
            .server_streaming(Request::new(msg("")), "/test.Raw/Split", Codec::default())
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
    });
}

// ---------------------------------------------------------------------------
// The gRPC interop compression cases
// (grpc/doc/interop-test-descriptions.md), with their messages cut to the
// fields they use.

#[derive(Clone, PartialEq, prost::Message)]
struct Payload {
    #[prost(bytes = "vec", tag = "2")]
    body: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct BoolValue {
    #[prost(bool, tag = "1")]
    value: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SimpleRequest {
    #[prost(int32, tag = "2")]
    response_size: i32,
    #[prost(message, optional, tag = "3")]
    payload: Option<Payload>,
    #[prost(message, optional, tag = "6")]
    response_compressed: Option<BoolValue>,
    #[prost(message, optional, tag = "8")]
    expect_compressed: Option<BoolValue>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SimpleResponse {
    #[prost(message, optional, tag = "1")]
    payload: Option<Payload>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StreamingInputCallRequest {
    #[prost(message, optional, tag = "1")]
    payload: Option<Payload>,
    #[prost(message, optional, tag = "2")]
    expect_compressed: Option<BoolValue>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StreamingInputCallResponse {
    #[prost(int32, tag = "1")]
    aggregated_payload_size: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ResponseParameters {
    #[prost(int32, tag = "1")]
    size: i32,
    #[prost(message, optional, tag = "3")]
    compressed: Option<BoolValue>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StreamingOutputCallRequest {
    #[prost(message, repeated, tag = "2")]
    response_parameters: Vec<ResponseParameters>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StreamingOutputCallResponse {
    #[prost(message, optional, tag = "1")]
    payload: Option<Payload>,
}

fn payload(size: usize) -> Option<Payload> {
    Some(Payload {
        body: vec![0; size],
    })
}

fn flag(value: bool) -> Option<BoolValue> {
    Some(BoolValue { value })
}

/// The interop server's check of `expect_compressed`: a message expected to
/// be compressed that isn't fails with `InvalidArgument`.
fn expect(expected: &Option<BoolValue>, compressed: bool) -> Result<(), Reply> {
    if expected.as_ref().is_some_and(|e| e.value) && !compressed {
        return Err(Reply::error(
            Code::InvalidArgument,
            "expected a compressed message",
        ));
    }
    Ok(())
}

/// The interop server's `UnaryCall` and `StreamingInputCall`, raw, so that
/// it sees each request message's compressed flag. It takes gzip.
async fn interop_raw_server() -> SocketAddr {
    raw_server(|head, messages| async move {
        let encoding = head.headers.get("grpc-encoding").map(|v| v.as_bytes());
        let decode = |(compressed, m): (bool, Bytes)| match (compressed, encoding) {
            (false, _) => (false, m),
            (true, Some(b"gzip")) => (true, Bytes::from(gunzip(&m))),
            (true, _) => panic!("compressed with no gzip encoding"),
        };
        let messages: Vec<(bool, Bytes)> = messages.into_iter().map(decode).collect();
        match head.uri.path() {
            "/grpc.testing.TestService/UnaryCall" => {
                let (compressed, m) = messages[0].clone();
                let req = SimpleRequest::decode(m).unwrap();
                if let Err(reply) = expect(&req.expect_compressed, compressed) {
                    return reply;
                }
                let resp = SimpleResponse {
                    payload: payload(req.response_size as usize),
                };
                Reply::ok(vec![(false, resp.encode_to_vec())])
            }
            "/grpc.testing.TestService/StreamingInputCall" => {
                let mut size = 0;
                for (compressed, m) in messages {
                    let req = StreamingInputCallRequest::decode(m).unwrap();
                    if let Err(reply) = expect(&req.expect_compressed, compressed) {
                        return reply;
                    }
                    size += req.payload.map_or(0, |p| p.body.len());
                }
                let resp = StreamingInputCallResponse {
                    aggregated_payload_size: size as i32,
                };
                Reply::ok(vec![(false, resp.encode_to_vec())])
            }
            _ => Reply::error(Code::Unimplemented, "no such method"),
        }
    })
    .await
}

#[test]
fn interop_client_compressed_unary() {
    rt::test(|| async {
        let addr = interop_raw_server().await;
        let unary = |c: Client<Channel>, expect_compressed: bool| async move {
            let req = SimpleRequest {
                response_size: 314159,
                payload: payload(271828),
                expect_compressed: flag(expect_compressed),
                ..Default::default()
            };
            c.unary(
                Request::new(req),
                "/grpc.testing.TestService/UnaryCall",
                ProstCodec::<SimpleRequest, SimpleResponse>::default(),
            )
            .await
        };
        // The probe: expected compressed, sent plain.
        let err = unary(client(addr), true).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        // Expected compressed, sent compressed.
        let gz = client(addr).send_compressed(CompressionEncoding::Gzip);
        let r = unary(gz, true).await.unwrap();
        assert_eq!(r.into_inner().payload.unwrap().body.len(), 314159);
        // Expected plain, sent plain.
        let r = unary(client(addr), false).await.unwrap();
        assert_eq!(r.into_inner().payload.unwrap().body.len(), 314159);
    });
}

#[test]
fn interop_client_compressed_streaming() {
    rt::test(|| async {
        let addr = interop_raw_server().await;
        let call = |c: Client<Channel>, reqs: Vec<StreamingInputCallRequest>| async move {
            c.client_streaming(
                Request::new(stream::iter(reqs)),
                "/grpc.testing.TestService/StreamingInputCall",
                ProstCodec::<StreamingInputCallRequest, StreamingInputCallResponse>::default(),
            )
            .await
        };
        let req = |size, expect_compressed| StreamingInputCallRequest {
            payload: payload(size),
            expect_compressed: flag(expect_compressed),
        };
        // The probe: expected compressed, sent plain.
        let err = call(client(addr), vec![req(27182, true)])
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        // The first message expected compressed, the second not (grpc-compio
        // compresses every message of a compressed call; the server takes
        // either for the second).
        let gz = client(addr).send_compressed(CompressionEncoding::Gzip);
        let r = call(gz, vec![req(27182, true), req(45904, false)])
            .await
            .unwrap();
        assert_eq!(r.into_inner().aggregated_payload_size, 73086);
    });
}

/// The interop server's `UnaryCall` and `StreamingOutputCall` on
/// grpc-compio's server, which sends gzip. `UnaryCall` turns compression off
/// with `Response::disable_compression`; `StreamingOutputCall` decides per
/// message, with the raw `Call` API.
struct Interop;

impl NamedService for Interop {
    const NAME: &'static str = "grpc.testing.TestService";
}

impl Service for Interop {
    async fn call(&self, mut call: Call) -> Status {
        match call.path() {
            "/grpc.testing.TestService/UnaryCall" => {
                Grpc::new(ProstCodec::<SimpleResponse, SimpleRequest>::default())
                    .send_compressed(CompressionEncoding::Gzip)
                    .unary(call, |req| async move {
                        let req = req.into_inner();
                        let mut resp = Response::new(SimpleResponse {
                            payload: payload(req.response_size as usize),
                        });
                        if !req.response_compressed.is_some_and(|c| c.value) {
                            resp.disable_compression();
                        }
                        Ok(resp)
                    })
                    .await
            }
            "/grpc.testing.TestService/StreamingOutputCall" => {
                let accepts_gzip = call
                    .headers()
                    .get("grpc-accept-encoding")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.split(',').any(|e| e.trim() == "gzip"));
                let req = match call.requests.single().await {
                    Ok(m) => StreamingOutputCallRequest::decode(m).unwrap(),
                    Err(status) => return status,
                };
                let mut headers = http::HeaderMap::new();
                if accepts_gzip {
                    headers.insert("grpc-encoding", http::HeaderValue::from_static("gzip"));
                }
                call.responses
                    .set_metadata(grpc_compio::metadata::MetadataMap::from_headers(headers));
                for p in req.response_parameters {
                    let m = StreamingOutputCallResponse {
                        payload: payload(p.size as usize),
                    }
                    .encode_to_vec();
                    let sent = if accepts_gzip && p.compressed.is_some_and(|c| c.value) {
                        call.responses
                            .send_compressed_message(gzip(&m).into())
                            .await
                    } else {
                        call.responses.send_message(m.into()).await
                    };
                    if let Err(status) = sent {
                        return status;
                    }
                }
                Status::ok("")
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[test]
fn interop_server_compressed_unary() {
    rt::test(|| async {
        let server = start(Interop, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for compressed in [true, false] {
            let req = SimpleRequest {
                response_size: 314159,
                payload: payload(271828),
                response_compressed: flag(compressed),
                ..Default::default()
            };
            // The flag of the response message, seen raw.
            let head = request(
                "/grpc.testing.TestService/UnaryCall",
                &[("grpc-accept-encoding", "gzip")],
            );
            let answer = call(&mut send, head, framed_msg(&req)).await;
            assert_eq!(answer.code(), Code::Ok);
            let messages = unframe(answer.data.clone());
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].0, compressed);
            // And grpc-compio's client reads either.
            let r = client(server.addr)
                .accept_compressed(CompressionEncoding::Gzip)
                .unary(
                    Request::new(req),
                    "/grpc.testing.TestService/UnaryCall",
                    ProstCodec::<SimpleRequest, SimpleResponse>::default(),
                )
                .await
                .unwrap();
            assert_eq!(r.into_inner().payload.unwrap().body.len(), 314159);
        }
        server.shutdown().await;
    });
}

#[test]
fn interop_server_compressed_streaming() {
    rt::test(|| async {
        let server = start(Interop, Server::builder()).await;
        let req = StreamingOutputCallRequest {
            response_parameters: vec![
                ResponseParameters {
                    size: 31415,
                    compressed: flag(true),
                },
                ResponseParameters {
                    size: 92653,
                    compressed: flag(false),
                },
            ],
        };
        // The flags of the response messages, seen raw.
        let mut send = connect(server.addr).await;
        let head = request(
            "/grpc.testing.TestService/StreamingOutputCall",
            &[("grpc-accept-encoding", "gzip")],
        );
        let answer = call(&mut send, head, framed_msg(&req)).await;
        assert_eq!(answer.code(), Code::Ok);
        let flags: Vec<bool> = unframe(answer.data.clone())
            .iter()
            .map(|(c, _)| *c)
            .collect();
        assert_eq!(flags, [true, false]);
        // And grpc-compio's client reads both.
        let r = client(server.addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .server_streaming(
                Request::new(req),
                "/grpc.testing.TestService/StreamingOutputCall",
                ProstCodec::<StreamingOutputCallRequest, StreamingOutputCallResponse>::default(),
            )
            .await
            .unwrap();
        let mut s = r.into_inner();
        let mut sizes = Vec::new();
        while let Some(m) = s.message().await.unwrap() {
            sizes.push(m.payload.unwrap().body.len());
        }
        assert_eq!(sizes, [31415, 92653]);
        server.shutdown().await;
    });
}

/// `data` compressed with `encoding` at its default level.
fn packed(encoding: CompressionEncoding, data: &[u8]) -> Vec<u8> {
    match encoding {
        CompressionEncoding::Gzip => gzip(data),
        CompressionEncoding::Deflate => {
            let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(data).unwrap();
            e.finish().unwrap()
        }
        CompressionEncoding::Zstd => zstd::bulk::compress(data, 0).unwrap(),
        other => panic!("no encoding {other:?}"),
    }
}

/// What a compressed request puts on the wire: each message compressed at
/// the encoding's default level, after a prefix with the compressed flag.
/// Holds whether the client compresses before or after a call's hooks.
#[test]
fn compressed_requests_are_byte_identical_on_the_wire() {
    rt::test(|| async {
        type Seen = Vec<Vec<(bool, Bytes)>>;
        let seen: Rc<std::cell::RefCell<Seen>> = Rc::default();
        let addr = {
            let seen = seen.clone();
            raw_server(move |_, messages| {
                seen.borrow_mut().push(messages);
                async { Reply::ok(vec![(false, msg("ok").encode_to_vec())]) }
            })
            .await
        };
        let text = "a message long enough to compress well, well, well";
        for encoding in ENCODINGS {
            let grpc = client(addr).send_compressed(encoding);
            grpc.unary(Request::new(msg(text)), "/test.Zip/Echo", Codec::default())
                .await
                .unwrap();
            let words = stream::iter(["one", "two", "three"].map(msg));
            grpc.client_streaming(Request::new(words), "/test.Zip/Concat", Codec::default())
                .await
                .unwrap();
            let want = |texts: &[&str]| -> Vec<(bool, Bytes)> {
                texts
                    .iter()
                    .map(|t| (true, Bytes::from(packed(encoding, &msg(t).encode_to_vec()))))
                    .collect()
            };
            let seen: Vec<_> = seen.borrow_mut().drain(..).collect();
            assert_eq!(
                seen,
                vec![want(&[text]), want(&["one", "two", "three"])],
                "{encoding}"
            );
        }
    });
}
