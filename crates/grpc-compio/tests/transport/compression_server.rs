//! The server's compression, with a raw h2 client: requests in each
//! encoding, compressed responses, unknown encodings and compression bombs.
//! Runs on compio and, with `--cfg grpc_compio_sim`, under the deterministic
//! runtime.

#![cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]

use crate::common;

use std::io::{Read, Write};

use bytes::{BufMut, Bytes, BytesMut};
use common::*;
use grpc_compio::codec::{CompressionEncoding, ProstCodec};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Response, Status};
use prost::Message;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

fn msg(text: &str) -> Msg {
    Msg { text: text.into() }
}

const ENCODINGS: [&str; 3] = ["gzip", "deflate", "zstd"];

fn compress(encoding: &str, data: &[u8]) -> Vec<u8> {
    match encoding {
        "gzip" => {
            let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(data).unwrap();
            e.finish().unwrap()
        }
        "deflate" => {
            let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(data).unwrap();
            e.finish().unwrap()
        }
        "zstd" => zstd::bulk::compress(data, 0).unwrap(),
        other => panic!("no encoding {other}"),
    }
}

fn decompress(encoding: &str, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    match encoding {
        "gzip" => flate2::read::GzDecoder::new(data).read_to_end(&mut out),
        "deflate" => flate2::read::ZlibDecoder::new(data).read_to_end(&mut out),
        "zstd" => zstd::stream::read::Decoder::new(data)
            .unwrap()
            .read_to_end(&mut out),
        other => panic!("no encoding {other}"),
    }
    .unwrap();
    out
}

/// `message` after a prefix with the compressed flag.
fn framed_compressed(message: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_u8(1);
    out.put_u32(message.len() as u32);
    out.put_slice(message);
    out.freeze()
}

/// The messages of an answer, with their compressed flags.
fn flagged(answer: &Answer) -> Vec<(bool, Bytes)> {
    let mut out = Vec::new();
    let mut data = answer.data.clone();
    while !data.is_empty() {
        let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
        out.push((data[0] == 1, data.slice(5..5 + len)));
        data = data.slice(5 + len..);
    }
    out
}

/// The messages of an answer, decompressed with `encoding` where flagged.
fn decoded(answer: &Answer, encoding: &str) -> Vec<Msg> {
    flagged(answer)
        .into_iter()
        .map(|(compressed, m)| {
            let m = if compressed {
                Bytes::from(decompress(encoding, &m))
            } else {
                m
            };
            Msg::decode(m).unwrap()
        })
        .collect()
}

/// A service that accepts and sends every encoding, except on `Strict`.
struct Zip;

impl NamedService for Zip {
    const NAME: &'static str = "test.Zip";
}

fn all_encodings() -> Grpc<ProstCodec<Msg, Msg>> {
    Grpc::new(ProstCodec::default())
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Deflate)
        .accept_compressed(CompressionEncoding::Zstd)
        .send_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Deflate)
        .send_compressed(CompressionEncoding::Zstd)
}

impl Service for Zip {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = all_encodings();
        match call.path() {
            "/test.Zip/Echo" => {
                grpc.unary(call, |req| async move {
                    let plain = req.metadata().get("x-plain").is_some();
                    let mut resp = Response::new(req.into_inner());
                    if plain {
                        resp.disable_compression();
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Concat" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s = req.into_inner();
                    let mut all = String::new();
                    while let Some(m) = s.message().await? {
                        all.push_str(&m.text);
                    }
                    Ok(Response::new(msg(&all)))
                })
                .await
            }
            "/test.Zip/Split" => {
                grpc.server_streaming(call, |req| async move {
                    let text = req.into_inner().text;
                    let items: Vec<Result<Msg, Status>> =
                        text.split(' ').map(|word| Ok(msg(word))).collect();
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            // Raw: answers with each request message's compressed flag.
            "/test.Zip/Flags" => {
                let mut call = call;
                let encoding = match call.headers().get("grpc-encoding").map(|v| v.as_bytes()) {
                    Some(b"gzip") => Some(CompressionEncoding::Gzip),
                    Some(b"deflate") => Some(CompressionEncoding::Deflate),
                    Some(b"zstd") => Some(CompressionEncoding::Zstd),
                    _ => None,
                };
                call.requests.set_encoding(encoding);
                let mut flags = String::new();
                loop {
                    match call.requests.message().await {
                        Ok(Some(_)) => flags.push(if call.requests.is_last_message_compressed() {
                            '1'
                        } else {
                            '0'
                        }),
                        Ok(None) => break,
                        Err(status) => return status,
                    }
                }
                match call
                    .responses
                    .send_message(msg(&flags).encode_to_vec().into())
                    .await
                {
                    Ok(()) => Status::ok(""),
                    Err(status) => status,
                }
            }
            "/test.Zip/Strict" => {
                Grpc::new(ProstCodec::<Msg, Msg>::default())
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
fn compressed_unary_request_in_each_encoding() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for encoding in ENCODINGS {
            let body = compress(encoding, &msg("hello").encode_to_vec());
            let req = request("/test.Zip/Echo", &[("grpc-encoding", encoding)]);
            let answer = call(&mut send, req, framed_compressed(&body)).await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            // The client accepts no encoding: the response isn't compressed.
            assert_eq!(answer.headers.get("grpc-encoding"), None);
            assert_eq!(
                answer.headers["grpc-accept-encoding"],
                "gzip,deflate,zstd,identity"
            );
            assert!(!flagged(&answer)[0].0);
            assert_eq!(answer.decoded::<Msg>(), vec![msg("hello")]);
        }
        server.shutdown().await;
    });
}

#[test]
fn response_compressed_in_the_encoding_the_client_accepts() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for encoding in ENCODINGS {
            let accept = format!("snappy, {encoding},identity");
            let req = request("/test.Zip/Echo", &[("grpc-accept-encoding", &accept)]);
            let answer = call(&mut send, req, framed_msg(&msg("hi"))).await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            assert_eq!(answer.headers["grpc-encoding"], encoding);
            assert!(flagged(&answer)[0].0, "{encoding}");
            assert_eq!(decoded(&answer, encoding), vec![msg("hi")]);
        }
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_compresses_every_message() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for encoding in ENCODINGS {
            let body = compress(encoding, &msg("a b c").encode_to_vec());
            let req = request(
                "/test.Zip/Split",
                &[
                    ("grpc-encoding", encoding),
                    ("grpc-accept-encoding", encoding),
                ],
            );
            let answer = call(&mut send, req, framed_compressed(&body)).await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            assert!(flagged(&answer).iter().all(|(c, _)| *c), "{encoding}");
            assert_eq!(
                decoded(&answer, encoding),
                vec![msg("a"), msg("b"), msg("c")]
            );
        }
        server.shutdown().await;
    });
}

#[test]
fn request_stream_mixes_compressed_and_plain_messages() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for encoding in ENCODINGS {
            let mut body = BytesMut::new();
            body.put(framed_compressed(&compress(
                encoding,
                &msg("one ").encode_to_vec(),
            )));
            body.put(framed_msg(&msg("two ")));
            body.put(framed_compressed(&compress(
                encoding,
                &msg("three").encode_to_vec(),
            )));
            let req = request("/test.Zip/Concat", &[("grpc-encoding", encoding)]);
            let answer = call(&mut send, req, body.freeze()).await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            assert_eq!(answer.decoded::<Msg>(), vec![msg("one two three")]);
        }
        server.shutdown().await;
    });
}

#[test]
fn a_handler_sees_which_request_messages_were_compressed() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for encoding in ENCODINGS {
            let mut body = BytesMut::new();
            body.put(framed_compressed(&compress(
                encoding,
                &msg("a").encode_to_vec(),
            )));
            body.put(framed_msg(&msg("b")));
            body.put(framed_msg(&msg("c")));
            body.put(framed_compressed(&compress(
                encoding,
                &msg("d").encode_to_vec(),
            )));
            let req = request("/test.Zip/Flags", &[("grpc-encoding", encoding)]);
            let answer = call(&mut send, req, body.freeze()).await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            assert_eq!(answer.decoded::<Msg>(), vec![msg("1001")], "{encoding}");
        }
        server.shutdown().await;
    });
}

#[test]
fn disable_compression_sends_the_response_plain() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        let req = request(
            "/test.Zip/Echo",
            &[("grpc-accept-encoding", "gzip"), ("x-plain", "1")],
        );
        let answer = call(&mut send, req, framed_msg(&msg("plain"))).await;
        assert_eq!(answer.code(), Code::Ok);
        // The call has an encoding, but this message goes without it.
        assert_eq!(answer.headers["grpc-encoding"], "gzip");
        assert!(!flagged(&answer)[0].0);
        assert_eq!(answer.decoded::<Msg>(), vec![msg("plain")]);
        server.shutdown().await;
    });
}

#[test]
fn unknown_encoding_is_unimplemented_with_the_accepted_ones() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        let req = request("/test.Zip/Echo", &[("grpc-encoding", "snappy")]);
        let answer = call(&mut send, req, framed(b"whatever")).await;
        assert_eq!(answer.code(), Code::Unimplemented);
        assert_eq!(
            answer.grpc()["grpc-accept-encoding"],
            "gzip,deflate,zstd,identity"
        );
        // A service that enabled none accepts only identity.
        let req = request("/test.Zip/Strict", &[("grpc-encoding", "gzip")]);
        let answer = call(&mut send, req, framed(b"whatever")).await;
        assert_eq!(answer.code(), Code::Unimplemented);
        assert_eq!(answer.grpc()["grpc-accept-encoding"], "identity");
        let req = request("/test.Zip/Strict", &[("grpc-encoding", "identity")]);
        let answer = call(&mut send, req, framed_msg(&msg("ok"))).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(answer.headers.get("grpc-accept-encoding"), None);
        server.shutdown().await;
    });
}

#[test]
fn compressed_flag_without_encoding_is_internal() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        let body = compress("gzip", &msg("x").encode_to_vec());
        let req = request("/test.Zip/Echo", &[]);
        let answer = call(&mut send, req, framed_compressed(&body)).await;
        assert_eq!(answer.code(), Code::Internal);
        server.shutdown().await;
    });
}

#[test]
fn corrupt_compressed_message_is_internal() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        for encoding in ENCODINGS {
            let req = request("/test.Zip/Echo", &[("grpc-encoding", encoding)]);
            let answer = call(&mut send, req, framed_compressed(b"not compressed")).await;
            assert_eq!(answer.code(), Code::Internal, "{encoding}");
        }
        server.shutdown().await;
    });
}

#[test]
fn compression_bomb_is_resource_exhausted() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        // 64 MiB of zeros, a few dozen KiB compressed, against the default
        // limit of 4 MiB.
        let bomb = Msg {
            text: "\0".repeat(64 << 20),
        }
        .encode_to_vec();
        for encoding in ENCODINGS {
            let body = compress(encoding, &bomb);
            assert!(body.len() < 4 << 20, "{encoding}: {}", body.len());
            let req = request("/test.Zip/Echo", &[("grpc-encoding", encoding)]);
            let answer = call(&mut send, req, framed_compressed(&body)).await;
            assert_eq!(answer.code(), Code::ResourceExhausted, "{encoding}");
        }
        server.shutdown().await;
    });
}

/// What a compressed response puts on the wire: each message compressed at
/// the encoding's default level, after a prefix with the compressed flag.
/// Holds whether the server compresses before or after a call's hooks.
#[test]
fn compressed_responses_are_byte_identical_on_the_wire() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let mut send = connect(server.addr).await;
        let expect = |encoding: &str, words: &[&str]| -> Bytes {
            let mut out = BytesMut::new();
            for word in words {
                out.put(framed_compressed(&compress(
                    encoding,
                    &msg(word).encode_to_vec(),
                )));
            }
            out.freeze()
        };
        for encoding in ENCODINGS {
            let accept = [("grpc-accept-encoding", encoding)];
            let text = "a message long enough to compress well, well, well";
            let answer = call(
                &mut send,
                request("/test.Zip/Echo", &accept),
                framed_msg(&msg(text)),
            )
            .await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            assert_eq!(answer.data, expect(encoding, &[text]), "unary {encoding}");

            let answer = call(
                &mut send,
                request("/test.Zip/Split", &accept),
                framed_msg(&msg("one two three")),
            )
            .await;
            assert_eq!(answer.code(), Code::Ok, "{encoding}");
            assert_eq!(
                answer.data,
                expect(encoding, &["one", "two", "three"]),
                "server streaming {encoding}"
            );
        }
        server.shutdown().await;
    });
}
