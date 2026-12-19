//! `OtelChannel`: A66's client metrics for each kind of call, and for calls
//! that fail, run past their deadline, are cancelled or never connect.
//! Runs on compio and under the deterministic runtime.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_otel::OtelChannel;

const STARTED: &str = "grpc.client.attempt.started";
const ATTEMPT: &str = "grpc.client.attempt.duration";
const CALL: &str = "grpc.client.call.duration";
const TARGET: &str = "test-target";

fn client(metrics: &Metrics, addr: SocketAddr) -> Client<OtelChannel<Channel>> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(OtelChannel::new(
        endpoint.connect_lazy(),
        &metrics.meter(),
        TARGET,
    ))
}

fn ended(name: &str, code: &str) -> [(&'static str, String); 3] {
    [
        ("grpc.method", name.to_owned()),
        ("grpc.target", TARGET.to_owned()),
        ("grpc.status", code.to_owned()),
    ]
}

/// Checks that one attempt and one call to `name` ended with `code`, and
/// returns the call's duration in seconds.
async fn one_call(metrics: &Metrics, name: &str, code: &str) -> f64 {
    let attrs = ended(name, code);
    let attrs: Vec<(&str, &str)> = attrs.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let (calls, seconds) = metrics.settle(CALL, &attrs, 1).await;
    assert_eq!(calls, 1, "{name} {code}");
    assert_eq!(metrics.histogram(ATTEMPT, &attrs), (1, seconds), "{name}");
    assert_eq!(
        metrics.counter(STARTED, &[("grpc.method", name), ("grpc.target", TARGET)]),
        1,
        "{name}"
    );
    seconds
}

#[test]
fn every_call_kind() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let input = futures_util::stream::iter((1..=10).map(num));
        c.client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        let resp = c
            .server_streaming(Request::new(num(3)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().count().await, 3);
        let input = futures_util::stream::iter((1..=5).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().count().await, 5);

        for name in [
            "test.Svc/Echo",
            "test.Svc/Sum",
            "test.Svc/Count",
            "test.Svc/Double",
        ] {
            one_call(&metrics, name, "OK").await;
        }
        // Started has the method and the target; the others add the status.
        for p in metrics.points(STARTED) {
            assert_eq!(p.attributes.len(), 2, "{p:?}");
        }
        c.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn errors() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        one_call(&metrics, "test.Svc/Fail", "INVALID_ARGUMENT").await;
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        one_call(&metrics, "test.Svc/Nope", "UNIMPLEMENTED").await;
        c.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        // Connect first: the deadline is about the call, and a dial that
        // outlasts it under load would end the call before its attempt
        // started, with no attempt metrics.
        c.inner().inner().ready().await.unwrap();
        let mut req = Request::new(num(0));
        req.set_timeout(Duration::from_millis(50));
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let seconds = one_call(&metrics, "test.Svc/Sleep", "DEADLINE_EXCEEDED").await;
        assert!(seconds >= 0.05, "{seconds}");
        c.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn cancelled_by_dropping_the_call() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        assert!(metrics.points(CALL).is_empty());
        drop(s);
        one_call(&metrics, "test.Svc/Forever", "CANCELLED").await;
        c.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn unavailable_when_nothing_listens() {
    rt::test(|| async {
        let metrics = Metrics::new();
        // A port that was bound and is now closed.
        let server = start(Server::builder()).await;
        let addr = server.addr;
        server.shutdown().await;
        let c = client(&metrics, addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        one_call(&metrics, "test.Svc/Echo", "UNAVAILABLE").await;
        c.inner().inner().close();
    });
}
