//! Generated clients and servers with compression: `send_compressed` and
//! `accept_compressed` on both. Runs on compio and under the deterministic
//! runtime.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use futures_util::stream;
use grpc_compio::codec::CompressionEncoding;
use grpc_compio::server::Server;
use grpc_compio::{Code, rt};

fn num(value: i64) -> Num {
    Num { value }
}

#[test]
fn compressed_both_ways() {
    rt::test(|| async {
        for encoding in [CompressionEncoding::Gzip, CompressionEncoding::Zstd] {
            let service = MathServer::new(Calc::default())
                .accept_compressed(encoding)
                .send_compressed(encoding);
            let server = start(service, Server::builder()).await;
            let client = MathClient::connect(format!("http://{}", server.addr))
                .await
                .unwrap()
                .send_compressed(encoding)
                .accept_compressed(encoding);

            let r = client.double(num(21)).await.unwrap();
            assert_eq!(
                r.metadata().get("grpc-encoding").unwrap(),
                encoding.as_str()
            );
            assert_eq!(r.into_inner().value, 42);

            let r = client.sum(stream::iter((1..=10).map(num))).await.unwrap();
            assert_eq!(r.into_inner().value, 55);

            drop(client);
            server.shutdown().await;
        }
    });
}

#[test]
fn server_without_compression_refuses_compressed_requests() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let client = MathClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap()
            .send_compressed(CompressionEncoding::Gzip);
        let err = client.double(num(1)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        // Responses go plain to a client that accepts gzip, from a server
        // that sends none.
        let client = MathClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap()
            .accept_compressed(CompressionEncoding::Gzip);
        let r = client.double(num(2)).await.unwrap();
        assert!(r.metadata().get("grpc-encoding").is_none());
        assert_eq!(r.into_inner().value, 4);
        drop(client);
        server.shutdown().await;
    });
}

// --- Per-message write options through generated code -----------------------

#[path = "../../../crates/grpc-compio/tests/common/wire.rs"]
mod wire;

use futures_util::StreamExt;
use grpc_compio::codec::{Outgoing, Streaming, WriteOptions};
use grpc_compio::codegen::BoxStream;
use grpc_compio::{Request, Response, Status};

use codegen_tests::pb::math_server::Math;

const PLAIN: WriteOptions = WriteOptions::new().compression(false);
const LAST: WriteOptions = WriteOptions::new().last_message(true);

/// The options of message `i` of a stream whose last is `last`: the first
/// plain, the last the last.
fn options_at(i: i64, last: i64) -> WriteOptions {
    match i {
        0 => PLAIN,
        i if i == last => LAST,
        _ => WriteOptions::new(),
    }
}

/// `Math` with boxed response streams whose messages carry options, as a
/// service's own `BoxStream` types do.
struct Optioned;

impl Math for Optioned {
    async fn double(&self, request: Request<Num>) -> Result<Response<Num>, Status> {
        Ok(Response::new(num(request.into_inner().value * 2)))
    }

    async fn sum(&self, request: Request<Streaming<Num>>) -> Result<Response<Num>, Status> {
        let mut stream = request.into_inner();
        let mut value = 0;
        while let Some(n) = stream.message().await? {
            value += n.value;
        }
        Ok(Response::new(num(value)))
    }

    type CountStream = BoxStream<Outgoing<Num>>;

    /// `n` messages: the first plain, the last the last, and then a stream
    /// that never ends.
    async fn count(&self, request: Request<Num>) -> Result<Response<Self::CountStream>, Status> {
        let n = request.into_inner().value;
        let messages = stream::iter(0..n)
            .map(move |i| Ok(Outgoing::new(num(i), options_at(i, n - 1))))
            .chain(stream::pending());
        Ok(Response::new(Box::pin(messages)))
    }

    type EchoStream = BoxStream<Outgoing<Num>>;

    /// Echoes every message plain, ending the call after the third.
    async fn echo(
        &self,
        request: Request<Streaming<Num>>,
    ) -> Result<Response<Self::EchoStream>, Status> {
        let answers = request.into_inner().take(3).enumerate().map(|(i, n)| {
            let options = if i == 2 {
                PLAIN.last_message(true)
            } else {
                PLAIN
            };
            n.map(|n| Outgoing::new(n, options))
        });
        Ok(Response::new(Box::pin(answers.chain(stream::pending()))))
    }
}

#[test]
fn generated_code_sends_each_message_by_its_options() {
    rt::test(|| async {
        let gzip = CompressionEncoding::Gzip;
        let service = MathServer::new(Optioned)
            .accept_compressed(gzip)
            .send_compressed(gzip);
        let server = start(service, Server::builder()).await;
        let wait = std::time::Duration::from_secs(5);
        let client = |addr| async move {
            MathClient::connect(format!("http://{addr}"))
                .await
                .unwrap()
                .send_compressed(gzip)
                .accept_compressed(gzip)
        };

        // A boxed response stream: plain, compressed, then the last, after
        // which the never-ending stream is not read.
        let (addr, seen) = wire::relay(server.addr).await;
        let c = client(addr).await;
        let replies = c.count(num(3)).await.unwrap().into_inner();
        let got: Vec<i64> = rt::timeout(wait, replies.map(|n| n.unwrap().value).collect())
            .await
            .expect("the last message ended the call");
        assert_eq!(got, [0, 1, 2]);
        let flags = wire::compressed_flags(&wire::response_frames(&seen));
        assert_eq!(flags, [false, true, true]);
        drop(c);

        // Requests from a generated client: the last ends the request on its
        // DATA frame though the stream never ends.
        let (addr, seen) = wire::relay(server.addr).await;
        let c = client(addr).await;
        let requests = stream::iter([
            Outgoing::new(num(1), PLAIN),
            Outgoing::from(num(2)),
            Outgoing::new(num(3), LAST),
        ])
        .chain(stream::pending());
        let sum = rt::timeout(wait, c.sum(requests))
            .await
            .expect("the last message ended the request")
            .unwrap();
        assert_eq!(sum.into_inner().value, 6);
        let frames = wire::request_frames(&seen);
        assert_eq!(wire::compressed_flags(&frames), [false, true, true]);
        let last = frames.last().unwrap();
        assert!(last.end_stream && !last.payload.is_empty(), "{frames:?}");
        drop(c);

        // Bidi, both sides boxed or never-ending, every answer plain.
        let (addr, seen) = wire::relay(server.addr).await;
        let c = client(addr).await;
        let requests = stream::iter((1..=3).map(|i| {
            let options = if i == 3 { LAST } else { WriteOptions::new() };
            Outgoing::new(num(i), options)
        }))
        .chain(stream::pending());
        let replies = c.echo(requests).await.unwrap().into_inner();
        let got: Vec<i64> = rt::timeout(wait, replies.map(|n| n.unwrap().value).collect())
            .await
            .expect("both sides ended with their last messages");
        assert_eq!(got, [1, 2, 3]);
        let flags = wire::compressed_flags(&wire::response_frames(&seen));
        assert_eq!(flags, [false, false, false]);

        // Plain streams still work as before.
        let r = c.sum(stream::iter((1..=4).map(num))).await.unwrap();
        assert_eq!(r.into_inner().value, 10);
        drop(c);
        server.shutdown().await;
    });
}

// --- Write options through default method stubs ------------------------------

use codegen_tests::stubs;
use grpc_compio::codegen::box_stream;

/// `Math` with default method stubs: `count` sends each message by its
/// options, `echo` sends plain messages, `sum` and `double` are left out.
struct Stubbed;

impl stubs::math_server::Math for Stubbed {
    /// `n` messages: the first plain, the last the last, and then a stream
    /// that never ends.
    async fn count(
        &self,
        request: Request<stubs::Num>,
    ) -> Result<Response<BoxStream<Outgoing<stubs::Num>>>, Status> {
        let n = request.into_inner().value;
        let messages = stream::iter(0..n)
            .map(move |i| {
                let message = stubs::Num { value: i };
                Ok::<_, Status>(Outgoing::new(message, options_at(i, n - 1)))
            })
            .chain(stream::pending());
        Ok(Response::new(box_stream(messages)))
    }

    /// Echoes each request message as it is, with the default options.
    async fn echo(
        &self,
        request: Request<Streaming<stubs::Num>>,
    ) -> Result<Response<BoxStream<Outgoing<stubs::Num>>>, Status> {
        Ok(Response::new(box_stream(request.into_inner())))
    }
}

#[test]
fn default_stubs_send_each_message_by_its_options() {
    rt::test(|| async {
        let gzip = CompressionEncoding::Gzip;
        let service = stubs::math_server::MathServer::new(Stubbed)
            .accept_compressed(gzip)
            .send_compressed(gzip);
        let server = start(service, Server::builder()).await;
        let wait = std::time::Duration::from_secs(5);

        // Plain, compressed, then the last, after which the never-ending
        // stream is not read.
        let (addr, seen) = wire::relay(server.addr).await;
        let c = MathClient::connect(format!("http://{addr}"))
            .await
            .unwrap()
            .accept_compressed(gzip);
        let replies = c.count(num(3)).await.unwrap().into_inner();
        let got: Vec<i64> = rt::timeout(wait, replies.map(|n| n.unwrap().value).collect())
            .await
            .expect("the last message ended the call");
        assert_eq!(got, [0, 1, 2]);
        let flags = wire::compressed_flags(&wire::response_frames(&seen));
        assert_eq!(flags, [false, true, true]);

        // Plain messages get the defaults: every one compressed.
        let replies = c
            .echo(stream::iter((1..=3).map(num)))
            .await
            .unwrap()
            .into_inner();
        let got: Vec<i64> = rt::timeout(wait, replies.map(|n| n.unwrap().value).collect())
            .await
            .expect("the echo ended with the requests");
        assert_eq!(got, [1, 2, 3]);
        let flags = wire::compressed_flags(&wire::response_frames(&seen));
        assert_eq!(flags, [false, true, true, true, true, true]);

        // A method left out answers Unimplemented.
        let err = c.double(num(1)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        drop(c);
        server.shutdown().await;
    });
}

/// A router that reads the message to route a call, and runs it here.
fn reads_the_message(req: &grpc_compio::routing::RouteRequest<'_>) -> grpc_compio::routing::Route {
    use grpc_compio::routing::Route;
    match req.message() {
        None => Route::ReadMessage,
        Some(_) => Route::Here,
    }
}

/// One slot whose router reads the message: the server checks it with the
/// generated service's own limit and encodings.
#[test]
fn a_routed_message_is_read_with_the_generated_servers_settings() {
    use grpc_compio::routing::{Lookup, Placement, RouteKey};

    #[derive(Clone)]
    struct Nowhere;
    impl Placement for Nowhere {
        fn lookup(&self, _key: RouteKey) -> Lookup {
            Lookup::Here
        }
    }

    rt::test(|| async {
        // The limit counts the bytes on the wire, as in the handler.
        let (slots, addr) = on_slots(1, |_slot, server: Server| {
            let service = MathServer::new(Calc::default()).max_decoding_message_size(3);
            server
                .route_by(Nowhere, reads_the_message)
                .add_service(service)
        })
        .await;
        let client = MathClient::connect(format!("http://{addr}")).await.unwrap();
        // Within the limit, and over it: the status the handler would give.
        assert_eq!(client.double(num(21)).await.unwrap().into_inner().value, 42);
        let over = client.double(num(1 << 40)).await.unwrap_err();
        assert_eq!(over.code(), Code::ResourceExhausted);
        drop(client);
        stop_slots(slots).await;

        let (slots, addr) = on_slots(1, |_slot, server: Server| {
            let service =
                MathServer::new(Calc::default()).accept_compressed(CompressionEncoding::Gzip);
            server
                .route_by(Nowhere, reads_the_message)
                .add_service(service)
        })
        .await;
        let client = MathClient::connect(format!("http://{addr}")).await.unwrap();
        // Gzip is accepted, zstd isn't.
        let gzip = client.clone().send_compressed(CompressionEncoding::Gzip);
        assert_eq!(gzip.double(num(2)).await.unwrap().into_inner().value, 4);
        let zstd = client.clone().send_compressed(CompressionEncoding::Zstd);
        let refused = zstd.double(num(2)).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unimplemented);
        drop((client, gzip, zstd));
        stop_slots(slots).await;
    });
}
