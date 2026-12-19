//! A generated client against a generated server: all four kinds of
//! method, errors, metadata and the message size limits. Runs on compio
//! and under the deterministic runtime.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use futures_util::StreamExt;
use futures_util::stream;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, rt};

fn num(value: i64) -> Num {
    Num { value }
}

async fn collect(mut s: grpc_compio::codec::Streaming<Num>) -> Vec<i64> {
    let mut out = Vec::new();
    while let Some(n) = s.message().await.unwrap() {
        out.push(n.value);
    }
    out
}

#[test]
fn all_four_kinds_of_method() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let client = MathClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap();

        let r = client.double(num(21)).await.unwrap();
        assert_eq!(r.into_inner().value, 42);

        let r = client.sum(stream::iter((1..=10).map(num))).await.unwrap();
        assert_eq!(r.into_inner().value, 55);

        let r = client.count(num(4)).await.unwrap();
        assert_eq!(collect(r.into_inner()).await, [0, 1, 2, 3]);

        let r = client.echo(stream::iter([1, 2, 3].map(num))).await.unwrap();
        assert_eq!(collect(r.into_inner()).await, [2, 4, 6]);

        // The response stream is a `Stream` too.
        let r = client.count(num(3)).await.unwrap();
        let got: Vec<i64> = r.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2]);

        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn calls_run_concurrently_on_one_client() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let client: MathClient<Channel> = MathClient::new(endpoint.connect_lazy());
        let calls = (0..10).map(|i| client.double(num(i)));
        let got: Vec<i64> = futures_util::future::join_all(calls)
            .await
            .into_iter()
            .map(|r| r.unwrap().into_inner().value)
            .collect();
        assert_eq!(got, (0..10).map(|i| i * 2).collect::<Vec<_>>());
        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn errors_and_metadata() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let client = MathClient::connect(format!("http://{}", server.addr))
            .await
            .unwrap();
        let err = client.double(num(-1)).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), "negative");

        let mut req = Request::new(num(1));
        req.metadata_mut().insert("x-tag", "a".parse().unwrap());
        let r = client.double(req).await.unwrap();
        assert_eq!(r.metadata().get("x-tag").unwrap(), "a");
        assert_eq!(r.into_inner().value, 2);
        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn message_size_limits() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let addr = format!("http://{}", server.addr);
        // A Num of 1000 encodes to 3 bytes.
        let client = MathClient::connect(addr.clone())
            .await
            .unwrap()
            .max_encoding_message_size(1);
        let err = client.double(num(1000)).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);

        let client = MathClient::connect(addr)
            .await
            .unwrap()
            .max_decoding_message_size(1);
        let err = client.double(num(1000)).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        drop(client);
        server.shutdown().await;
    });
}

#[test]
fn connect_fails_for_a_bad_endpoint() {
    rt::test(|| async {
        let err = MathClient::connect("ftp://example.com:1")
            .await
            .unwrap_err();
        assert!(matches!(err, grpc_compio::transport::Error::InvalidUri(_)));
    });
}
