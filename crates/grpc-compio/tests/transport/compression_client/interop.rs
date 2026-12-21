//! The gRPC interop compression cases, both sides, and byte-identical compressed requests.

use super::*;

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
