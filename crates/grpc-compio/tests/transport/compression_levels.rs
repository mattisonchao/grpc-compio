//! Per-call compression and compression levels, as gRPC C++ has them: a
//! call that picks its own algorithm, and levels that pick an algorithm on
//! the client, as a server default and per response. A relay between client
//! and server records the messages on the wire, to check the algorithm and
//! the compressed size. Runs on compio and on compio-sim.

#![cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]

use crate::common;
use crate::wire;

use std::net::SocketAddr;

use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{CompressionEncoding, CompressionLevel, ProstCodec};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};
use wire::{Data, request_frames, response_frames};

use CompressionEncoding::{Deflate, Gzip, Zstd};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Text that compresses, and to a size each algorithm tells apart.
fn text() -> String {
    (0..2_000).map(|i| format!("item-{i} ")).collect()
}

fn level(name: &str) -> CompressionLevel {
    match name {
        "none" => CompressionLevel::None,
        "low" => CompressionLevel::Low,
        "medium" => CompressionLevel::Medium,
        "high" => CompressionLevel::High,
        other => panic!("no level {other}"),
    }
}

/// Echoes, with the request's `grpc-encoding` in `x-request-encoding`.
/// Sends and accepts every encoding; a request's `x-level` sets the
/// response's level.
struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Levels";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        for e in [Gzip, Deflate, Zstd] {
            grpc = grpc.accept_compressed(e).send_compressed(e);
        }
        grpc.unary(call, |req| async move {
            let metadata = req.metadata().clone();
            let mut resp = Response::new(req.into_inner());
            if let Some(e) = metadata.get("grpc-encoding") {
                resp.metadata_mut().insert("x-request-encoding", e.clone());
            }
            if let Some(name) = metadata.get("x-level") {
                resp.set_compression_level(level(name.to_str().unwrap()));
            }
            Ok(resp)
        })
        .await
    }
}

/// One message on the wire: its encoding (from the headers) and whether
/// its flag says compressed, with its size.
#[derive(Debug, PartialEq)]
struct Sent {
    encoding: Option<String>,
    compressed: bool,
    len: usize,
}

/// The single gRPC message in `frames`.
fn message(frames: &[Data], encoding: Option<&str>) -> Sent {
    let body: Vec<u8> = frames.iter().flat_map(|f| f.payload.clone()).collect();
    let len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    assert_eq!(body.len(), 5 + len, "one message");
    Sent {
        encoding: encoding.map(str::to_owned),
        compressed: body[0] == 1,
        len,
    }
}

/// Makes one unary call through a relay with `client` set up by `setup`,
/// and gives back the request and response messages as sent.
async fn call(
    server: SocketAddr,
    setup: impl FnOnce(Client<Channel>) -> Client<Channel>,
    request: Request<Msg>,
) -> (Sent, Sent) {
    let (addr, wire) = wire::relay(server).await;
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let client = setup(Client::new(endpoint.connect_lazy()));
    let sent = request.get_ref().clone();
    let resp = client
        .unary(request, "/test.Levels/Echo", Codec::default())
        .await
        .unwrap();
    let metadata: MetadataMap = resp.metadata().clone();
    assert_eq!(resp.into_inner(), sent);
    let encoding = |name: &str| metadata.get(name).map(|e| e.to_str().unwrap());
    let request = message(&request_frames(&wire), encoding("x-request-encoding"));
    let response = message(&response_frames(&wire), encoding("grpc-encoding"));
    (request, response)
}

fn with_text() -> Request<Msg> {
    Request::new(Msg { text: text() })
}

fn sent(encoding: Option<&str>, len: usize) -> Sent {
    Sent {
        encoding: encoding.map(str::to_owned),
        compressed: encoding.is_some(),
        len,
    }
}

#[test]
fn one_call_picks_its_own_algorithm() {
    rt::test(|| async {
        let server = start(Echo, Server::builder()).await;
        let gzip_client = |c: Client<Channel>| c.send_compressed(Gzip);

        let (by_client, _) = call(server.addr, gzip_client, with_text()).await;
        assert_eq!(by_client.encoding.as_deref(), Some("gzip"));
        assert!(by_client.compressed);

        let mut zstd = with_text();
        zstd.set_send_compressed(Zstd);
        let (by_call, _) = call(server.addr, gzip_client, zstd).await;
        assert_eq!(by_call.encoding.as_deref(), Some("zstd"));
        assert!(by_call.compressed && by_call.len < by_client.len);

        // `None` sends the call uncompressed, and a later setting replaces
        // a level set before.
        let mut plain = with_text();
        plain.set_compression_level(CompressionLevel::High);
        plain.set_send_compressed(None);
        let (uncompressed, _) = call(server.addr, gzip_client, plain).await;
        assert_eq!(
            uncompressed,
            sent(None, prost::Message::encoded_len(&Msg { text: text() }))
        );

        // A client with no compression of its own sends one call compressed.
        let mut deflate = with_text();
        deflate.set_send_compressed(Deflate);
        let (by_call, _) = call(server.addr, |c| c, deflate).await;
        assert_eq!(by_call.encoding.as_deref(), Some("deflate"));
        assert!(by_call.compressed);
        server.shutdown().await;
    });
}

#[test]
fn client_levels_pick_among_its_own_encodings() {
    rt::test(|| async {
        let server = start(Echo, Server::builder()).await;
        let accepts_all = |c: Client<Channel>| {
            c.accept_compressed(Zstd)
                .accept_compressed(Gzip)
                .accept_compressed(Deflate)
        };
        let mut sizes = Vec::new();
        for (name, expected) in [
            ("none", None),
            ("low", Some("gzip")),
            ("medium", Some("deflate")),
            ("high", Some("zstd")),
        ] {
            let mut request = with_text();
            request.set_compression_level(level(name));
            let (sent, _) = call(server.addr, accepts_all, request).await;
            assert_eq!(sent.encoding.as_deref(), expected, "{name}");
            assert_eq!(sent.compressed, expected.is_some(), "{name}");
            sizes.push(sent.len);
        }
        // Each level up makes the request smaller.
        assert!(sizes.windows(2).all(|w| w[0] > w[1]), "{sizes:?}");

        // The encoding the client sends with counts too: of gzip and zstd,
        // `Medium` takes the higher. A level replaces `send_compressed`.
        let mut request = with_text();
        request.set_compression_level(CompressionLevel::Medium);
        let two = |c: Client<Channel>| c.accept_compressed(Gzip).send_compressed(Zstd);
        let (sent, _) = call(server.addr, two, request).await;
        assert_eq!(sent.encoding.as_deref(), Some("zstd"));
        let mut request = with_text();
        request.set_compression_level(CompressionLevel::Low);
        let (sent, _) = call(server.addr, two, request).await;
        assert_eq!(sent.encoding.as_deref(), Some("gzip"));

        // With no encodings of its own, every level sends uncompressed.
        let mut request = with_text();
        request.set_compression_level(CompressionLevel::High);
        let (sent, _) = call(server.addr, |c| c, request).await;
        assert_eq!(sent.encoding, None);
        assert!(!sent.compressed);
        server.shutdown().await;
    });
}

#[test]
fn server_default_level_picks_among_both_sides() {
    rt::test(|| async {
        let accepts = |encodings: &'static [CompressionEncoding]| {
            move |mut c: Client<Channel>| {
                for &e in encodings {
                    c = c.accept_compressed(e);
                }
                c
            }
        };
        let mut sizes = Vec::new();
        for (default, expected) in [
            (CompressionLevel::None, None),
            (CompressionLevel::Low, Some("gzip")),
            (CompressionLevel::Medium, Some("deflate")),
            (CompressionLevel::High, Some("zstd")),
        ] {
            let server = start(Echo, Server::builder().default_compression_level(default)).await;
            // The client's first choice, zstd, doesn't decide: the level does.
            let (_, resp) = call(server.addr, accepts(&[Zstd, Gzip, Deflate]), with_text()).await;
            assert_eq!(resp.encoding.as_deref(), expected, "{default:?}");
            assert_eq!(resp.compressed, expected.is_some(), "{default:?}");
            sizes.push(resp.len);
            server.shutdown().await;
        }
        assert!(sizes.windows(2).all(|w| w[0] > w[1]), "{sizes:?}");

        // Only what the client accepts is usable: of gzip and deflate,
        // `High` takes deflate.
        let server = start(
            Echo,
            Server::builder().default_compression_level(CompressionLevel::High),
        )
        .await;
        let (_, resp) = call(server.addr, accepts(&[Gzip, Deflate]), with_text()).await;
        assert_eq!(resp.encoding.as_deref(), Some("deflate"));
        // A client that accepts none gets identity.
        let (_, resp) = call(server.addr, accepts(&[]), with_text()).await;
        assert_eq!(resp.encoding, None);
        assert!(!resp.compressed);
        server.shutdown().await;
    });
}

#[test]
fn response_level_overrides_the_default() {
    rt::test(|| async {
        let accepts_all = |c: Client<Channel>| {
            c.accept_compressed(Zstd)
                .accept_compressed(Gzip)
                .accept_compressed(Deflate)
        };
        let with_level = |name: &'static str| {
            let mut request = with_text();
            request
                .metadata_mut()
                .insert("x-level", name.parse().unwrap());
            request
        };

        let server = start(
            Echo,
            Server::builder().default_compression_level(CompressionLevel::High),
        )
        .await;
        let (_, resp) = call(server.addr, accepts_all, with_level("low")).await;
        assert_eq!(resp.encoding.as_deref(), Some("gzip"));
        let (_, resp) = call(server.addr, accepts_all, with_level("none")).await;
        assert_eq!(resp.encoding, None);
        assert!(!resp.compressed);
        server.shutdown().await;

        // Without a default level, the client's first choice decides, unless
        // the response sets a level.
        let server = start(Echo, Server::builder().default_compression_level(None)).await;
        let (_, resp) = call(server.addr, accepts_all, with_text()).await;
        assert_eq!(resp.encoding.as_deref(), Some("zstd"));
        let (_, resp) = call(server.addr, accepts_all, with_level("medium")).await;
        assert_eq!(resp.encoding.as_deref(), Some("deflate"));
        server.shutdown().await;
    });
}
