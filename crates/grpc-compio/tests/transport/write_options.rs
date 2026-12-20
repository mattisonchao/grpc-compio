//! Per-message write options on the wire: a message sent uncompressed in a
//! call that compresses, and a last message that ends the stream. A relay
//! between client and server records the HTTP/2 frames each side sends.
//! Runs on compio and under the deterministic runtime.

#![cfg(feature = "gzip")]

use crate::common;
use crate::wire;

use std::net::SocketAddr;

use common::*;
use futures_util::{StreamExt, stream};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{CompressionEncoding, Outgoing, ProstCodec, Streaming, WriteOptions};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};
use wire::{compressed_flags, relay, request_frames, response_frames};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

/// A message that compresses well, so a compressed one is easy to tell.
fn msg(n: usize) -> Msg {
    Msg {
        text: format!("{n}:{}", "a".repeat(200)),
    }
}

type Codec = ProstCodec<Msg, Msg>;

const GZIP: CompressionEncoding = CompressionEncoding::Gzip;

/// How long a call that should end may take.
const WAIT: std::time::Duration = std::time::Duration::from_secs(5);

const PLAIN: WriteOptions = WriteOptions::new().compression(false);
const LAST: WriteOptions = WriteOptions::new().last_message(true);

/// Counts request messages; streams responses with options by the request:
/// the first plain, the second compressed, the third the last, and then
/// nothing more, ever.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Opts";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default())
            .accept_compressed(GZIP)
            .send_compressed(GZIP);
        match call.path() {
            "/test.Opts/Count" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Msg> = req.into_inner();
                    let mut n = 0;
                    while s.message().await?.is_some() {
                        n += 1;
                    }
                    Ok(Response::new(msg(n)))
                })
                .await
            }
            "/test.Opts/Three" => {
                grpc.server_streaming(call, |_req| async move {
                    let items = [
                        Outgoing::new(msg(1), PLAIN),
                        Outgoing::new(msg(2), WriteOptions::new()),
                        Outgoing::new(msg(3), LAST),
                    ];
                    let stream = stream::iter(items.map(Ok::<_, Status>)).chain(stream::pending());
                    Ok(Response::new(stream))
                })
                .await
            }
            "/test.Opts/Echo" => {
                grpc.streaming(call, |req| async move {
                    let s: Streaming<Msg> = req.into_inner();
                    // Each answer plain; the third the last.
                    let answers = s.take(3).enumerate().map(|(i, m)| {
                        let options = if i == 2 {
                            PLAIN.last_message(true)
                        } else {
                            PLAIN
                        };
                        m.map(|m| Outgoing::new(m, options))
                    });
                    Ok(Response::new(answers.chain(stream::pending())))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn client(addr: SocketAddr) -> Client<grpc_compio::client::Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
        .send_compressed(GZIP)
        .accept_compressed(GZIP)
}

// --- Tests ------------------------------------------------------------------

#[test]
fn a_request_message_goes_plain_by_its_options() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, wire) = relay(server.addr).await;
        let c = client(addr);
        let requests = stream::iter([
            Outgoing::new(msg(1), WriteOptions::new()),
            Outgoing::new(msg(2), PLAIN),
            // A plain message converts too.
            Outgoing::from(msg(3)),
        ]);
        let reply = c
            .client_streaming(Request::new(requests), "/test.Opts/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner(), msg(3));
        assert_eq!(
            compressed_flags(&request_frames(&wire)),
            [true, false, true]
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn a_last_request_message_ends_the_request_on_its_frame() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, wire) = relay(server.addr).await;
        let c = client(addr);
        // The stream never ends: the last message ends the request.
        let requests = stream::iter([Outgoing::from(msg(1)), Outgoing::new(msg(2), LAST)])
            .chain(stream::pending());
        let reply = rt::timeout(
            WAIT,
            c.client_streaming(Request::new(requests), "/test.Opts/Count", Codec::default()),
        )
        .await
        .expect("the request ended with its last message")
        .unwrap();
        assert_eq!(reply.into_inner(), msg(2));
        let frames = request_frames(&wire);
        let last = frames.last().unwrap();
        assert!(last.end_stream, "{frames:?}");
        assert!(
            !last.payload.is_empty(),
            "END_STREAM on an empty frame: {frames:?}"
        );
        assert_eq!(frames.iter().filter(|f| f.end_stream).count(), 1);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn a_unary_request_ends_on_its_data_frame() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, wire) = relay(server.addr).await;
        let c = client(addr);
        // A request stream that ends at once after its messages ends the
        // same way, with no option.
        let reply = c
            .client_streaming(
                Request::new(stream::iter([msg(1)])),
                "/test.Opts/Count",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner(), msg(1));
        let frames = request_frames(&wire);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert!(frames[0].end_stream);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn response_messages_follow_their_options() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, wire) = relay(server.addr).await;
        let c = client(addr);
        // The handler's stream never ends: its last message ends the call.
        let reply = rt::timeout(
            WAIT,
            c.server_streaming(Request::new(msg(0)), "/test.Opts/Three", Codec::default()),
        )
        .await
        .expect("in time")
        .unwrap();
        let got: Vec<Msg> = rt::timeout(WAIT, reply.into_inner().map(|m| m.unwrap()).collect())
            .await
            .expect("the call ended with its last message");
        assert_eq!(got, [msg(1), msg(2), msg(3)]);
        assert_eq!(
            compressed_flags(&response_frames(&wire)),
            [false, true, true]
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn bidi_messages_follow_their_options_both_ways() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, wire) = relay(server.addr).await;
        let c = client(addr);
        let requests = stream::iter([
            Outgoing::new(msg(1), PLAIN),
            Outgoing::new(msg(2), WriteOptions::new()),
            Outgoing::new(msg(3), PLAIN.last_message(true)),
        ])
        .chain(stream::pending());
        let reply = c
            .streaming(Request::new(requests), "/test.Opts/Echo", Codec::default())
            .await
            .unwrap();
        let got: Vec<Msg> = rt::timeout(WAIT, reply.into_inner().map(|m| m.unwrap()).collect())
            .await
            .expect("both sides ended with their last messages");
        assert_eq!(got, [msg(1), msg(2), msg(3)]);
        let requests = request_frames(&wire);
        assert_eq!(compressed_flags(&requests), [false, true, false]);
        assert!(requests.last().unwrap().end_stream, "{requests:?}");
        assert_eq!(
            compressed_flags(&response_frames(&wire)),
            [false, false, false]
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn raw_last_message_ends_the_request_on_its_frame() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (addr, wire) = relay(server.addr).await;
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let channel = endpoint.connect_lazy();
        let stream = grpc_compio::client::GrpcService::call(
            &channel,
            "/test.Opts/Count",
            Request::new(()),
            usize::MAX,
        )
        .await
        .unwrap();
        let bytes = |m: Msg| bytes::Bytes::from(prost::Message::encode_to_vec(&m));
        stream.send_message(bytes(msg(1))).await.unwrap();
        stream.send_last_message(bytes(msg(2))).await.unwrap();
        stream.headers().await.unwrap();
        let answer = stream.message().await.unwrap().unwrap();
        assert_eq!(<Msg as prost::Message>::decode(answer).unwrap(), msg(2));
        let frames = request_frames(&wire);
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert!(!frames[0].end_stream && frames[1].end_stream, "{frames:?}");
        drop(stream);
        channel.close();
        server.shutdown().await;
    });
}

/// A request message over the client's send limit in the middle of a client
/// stream fails the call with RESOURCE_EXHAUSTED, as gRPC C++ does: the
/// request doesn't end cleanly with the messages before it.
#[test]
fn an_oversized_stream_message_fails_the_call() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let c = Client::new(endpoint.connect_lazy()).max_encoding_message_size(100);
        let small = Msg { text: "x".into() };
        let requests = stream::iter([small.clone(), msg(2), small]);
        let result = rt::timeout(
            WAIT,
            c.client_streaming(Request::new(requests), "/test.Opts/Count", Codec::default()),
        )
        .await
        .expect("the call ends");
        match result {
            Ok(reply) => panic!("call succeeded with {:?}", reply.into_inner()),
            Err(status) => assert_eq!(status.code(), grpc_compio::Code::ResourceExhausted),
        }
        c.inner().close();
        server.shutdown().await;
    });
}

/// The same on a bidi stream: the response stream ends with
/// RESOURCE_EXHAUSTED.
#[test]
fn an_oversized_bidi_message_fails_the_call() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let c = Client::new(endpoint.connect_lazy()).max_encoding_message_size(100);
        let small = Msg { text: "x".into() };
        let requests = stream::iter([small.clone(), msg(2), small]);
        let ended = rt::timeout(WAIT, async {
            let mut responses = c
                .streaming(Request::new(requests), "/test.Opts/Echo", Codec::default())
                .await?
                .into_inner();
            while responses.message().await?.is_some() {}
            Ok::<_, Status>(())
        })
        .await
        .expect("the call ends");
        let status = ended.expect_err("the oversized message was dropped silently");
        assert_eq!(
            status.code(),
            grpc_compio::Code::ResourceExhausted,
            "{status:?}"
        );
        c.inner().close();
        server.shutdown().await;
    });
}
