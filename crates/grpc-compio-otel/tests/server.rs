//! `OtelObserver`: A66's server metrics for each kind of call, and for calls
//! that fail, run past their deadline or are cancelled. Runs on compio and
//! under the deterministic runtime.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_otel::OtelObserver;

const STARTED: &str = "grpc.server.call.started";
const DURATION: &str = "grpc.server.call.duration";
const SENT: &str = "grpc.server.call.sent_total_compressed_message_size";
const RCVD: &str = "grpc.server.call.rcvd_total_compressed_message_size";

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

async fn serve(metrics: &Metrics, server: Server) -> Running {
    start(server.observer(OtelObserver::new(&metrics.meter()))).await
}

fn method(name: &str) -> (&'static str, &str) {
    ("grpc.method", name)
}

fn status(name: &str) -> (&'static str, &str) {
    ("grpc.status", name)
}

#[test]
fn unary_ok_and_error() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        for i in 0..3 {
            c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
        }
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        let echo = [method("test.Svc/Echo"), status("OK")];
        let fail = [method("test.Svc/Fail"), status("INVALID_ARGUMENT")];
        assert_eq!(metrics.settle(DURATION, &echo, 3).await.0, 3);
        assert_eq!(metrics.settle(DURATION, &fail, 1).await.0, 1);
        assert_eq!(metrics.counter(STARTED, &[method("test.Svc/Echo")]), 3);
        assert_eq!(metrics.counter(STARTED, &[method("test.Svc/Fail")]), 1);
        // Started has only the method; the others add the status.
        for p in metrics.points(STARTED) {
            assert_eq!(p.attributes.len(), 1, "{p:?}");
        }
        // Message counts: one each way per Echo, none sent by Fail.
        assert_eq!(metrics.histogram(RCVD, &echo), (3, 3.0));
        assert_eq!(metrics.histogram(SENT, &echo), (3, 3.0));
        assert_eq!(metrics.histogram(RCVD, &fail), (1, 1.0));
        assert_eq!(metrics.histogram(SENT, &fail), (1, 0.0));
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn every_call_kind() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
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

        for (name, received, sent) in [
            ("test.Svc/Sum", 10.0, 1.0),
            ("test.Svc/Count", 1.0, 3.0),
            ("test.Svc/Double", 5.0, 5.0),
        ] {
            let attrs = [method(name), status("OK")];
            metrics.settle(DURATION, &attrs, 1).await;
            assert_eq!(metrics.counter(STARTED, &[method(name)]), 1, "{name}");
            assert_eq!(metrics.histogram(RCVD, &attrs), (1, received), "{name}");
            assert_eq!(metrics.histogram(SENT, &attrs), (1, sent), "{name}");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn unimplemented_method() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        let attrs = [method("test.Svc/Nope"), status("UNIMPLEMENTED")];
        assert_eq!(metrics.settle(DURATION, &attrs, 1).await.0, 1);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = serve(
            &metrics,
            Server::builder().timeout(Duration::from_millis(50)),
        )
        .await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let attrs = [method("test.Svc/Sleep"), status("DEADLINE_EXCEEDED")];
        let (count, seconds) = metrics.settle(DURATION, &attrs, 1).await;
        assert_eq!(count, 1);
        assert!(seconds >= 0.05, "{seconds}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn cancelled_by_the_client() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        let attrs = [method("test.Svc/Forever"), status("CANCELLED")];
        assert_eq!(metrics.settle(DURATION, &attrs, 1).await.0, 1);
        assert_eq!(metrics.counter(STARTED, &[method("test.Svc/Forever")]), 1);
        let (calls, sent) = metrics.histogram(SENT, &attrs);
        assert_eq!(calls, 1);
        assert!(sent >= 1.0, "{sent}");
        c.inner().close();
        server.shutdown().await;
    });
}
