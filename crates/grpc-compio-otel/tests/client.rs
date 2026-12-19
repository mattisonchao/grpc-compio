//! `OtelChannel`: A66's client metrics for each kind of call, for calls
//! that fail, run past their deadline, are cancelled or never connect, and
//! A78's split of a call into attempts (a transparent retry). Runs on
//! compio and under the deterministic runtime.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::transport::Server;
use grpc_compio::{Code, GrpcMethod, Request, rt};
use grpc_compio_otel::OtelChannel;

const STARTED: &str = "grpc.client.attempt.started";
const ATTEMPT: &str = "grpc.client.attempt.duration";
const SENT: &str = "grpc.client.attempt.sent_total_compressed_message_size";
const RCVD: &str = "grpc.client.attempt.rcvd_total_compressed_message_size";
const CALL: &str = "grpc.client.call.duration";
/// The target given, and as recorded (canonical: with a scheme).
const TARGET: &str = "test-target";
const RECORDED: &str = "dns:///test-target";

fn client(metrics: &Metrics, addr: SocketAddr) -> Client<OtelChannel<Channel>> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(OtelChannel::new(
        endpoint.connect_lazy(),
        &metrics.meter(),
        TARGET,
    ))
}

/// A request to `test.Svc/<method>` as a generated client makes it: named
/// with `GrpcMethod`, so the method is registered.
fn named<T>(message: T, method: &'static str) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(GrpcMethod::new("test.Svc", method));
    request
}

fn ended(name: &str, code: &str) -> [(&'static str, String); 3] {
    [
        ("grpc.method", name.to_owned()),
        ("grpc.target", RECORDED.to_owned()),
        ("grpc.status", code.to_owned()),
    ]
}

fn refs<'a>(attrs: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    attrs.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

/// Checks that one attempt and one call to `name` ended with `code`, and
/// returns the call's duration in seconds.
async fn one_call(metrics: &Metrics, name: &str, code: &str) -> f64 {
    let attrs = ended(name, code);
    let attrs = refs(&attrs);
    let (calls, seconds) = metrics.settle(CALL, &attrs, 1).await;
    assert_eq!(calls, 1, "{name} {code}");
    assert_eq!(metrics.histogram(ATTEMPT, &attrs), (1, seconds), "{name}");
    assert_eq!(
        metrics.counter(STARTED, &[("grpc.method", name), ("grpc.target", RECORDED)]),
        1,
        "{name}"
    );
    seconds
}

/// The bytes the one attempt to `name` sent and received.
fn sizes(metrics: &Metrics, name: &str, code: &str) -> (f64, f64) {
    let attrs = ended(name, code);
    let attrs = refs(&attrs);
    let (sent_n, sent) = metrics.histogram(SENT, &attrs);
    let (rcvd_n, rcvd) = metrics.histogram(RCVD, &attrs);
    assert_eq!((sent_n, rcvd_n), (1, 1), "{name}");
    (sent, rcvd)
}

#[test]
fn every_call_kind_with_its_sizes() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        c.unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let input = futures_util::stream::iter((1..=10).map(num));
        c.client_streaming(named(input, "Sum"), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        let resp = c
            .server_streaming(named(num(3), "Count"), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().count().await, 3);
        let input = futures_util::stream::iter((1..=5).map(num));
        let resp = c
            .streaming(named(input, "Double"), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().count().await, 5);

        // Bytes on the wire: two per non-zero message, none for `value: 0`.
        for (name, sent, rcvd) in [
            ("test.Svc/Echo", 2.0, 2.0),
            ("test.Svc/Sum", 20.0, 2.0),
            ("test.Svc/Count", 2.0, 4.0),
            ("test.Svc/Double", 10.0, 10.0),
        ] {
            one_call(&metrics, name, "OK").await;
            assert_eq!(sizes(&metrics, name, "OK"), (sent, rcvd), "{name}");
        }
        c.inner().inner().close();
        server.shutdown().await;
    });
}

/// Every instrument has A66's unit, and the attributes it names.
#[test]
fn units_and_attributes() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        c.unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        one_call(&metrics, "test.Svc/Echo", "OK").await;
        assert_eq!(metrics.unit(STARTED), "{attempt}");
        for name in [ATTEMPT, CALL] {
            assert_eq!(metrics.unit(name), "s", "{name}");
        }
        for name in [SENT, RCVD] {
            assert_eq!(metrics.unit(name), "By", "{name}");
        }
        let keys = |name| -> Vec<Vec<String>> {
            metrics
                .points(name)
                .into_iter()
                .map(|p| p.attributes.into_iter().map(|(k, _)| k).collect())
                .collect()
        };
        assert_eq!(keys(STARTED), [["grpc.method", "grpc.target"]]);
        for name in [ATTEMPT, SENT, RCVD, CALL] {
            assert_eq!(
                keys(name),
                [["grpc.method", "grpc.status", "grpc.target"]],
                "{name}"
            );
        }
        c.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn generic_calls_are_other_unless_asked() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        one_call(&metrics, "other", "OK").await;

        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let all = Client::new(
            OtelChannel::new(endpoint.connect_lazy(), &metrics.meter(), TARGET)
                .record_all_methods(true),
        );
        all.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        one_call(&metrics, "test.Svc/Echo", "OK").await;
        c.inner().inner().close();
        all.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn targets_are_canonical() {
    let metrics = Metrics::new();
    let channel = || Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    let meter = metrics.meter();
    assert_eq!(
        OtelChannel::new(channel(), &meter, TARGET).target(),
        RECORDED
    );
    assert_eq!(
        OtelChannel::new(channel(), &meter, "xds:///svc").target(),
        "xds:///svc"
    );
}

#[test]
fn errors() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        let err = c
            .unary(named(num(1), "Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        one_call(&metrics, "test.Svc/Fail", "INVALID_ARGUMENT").await;
        assert_eq!(
            sizes(&metrics, "test.Svc/Fail", "INVALID_ARGUMENT"),
            (2.0, 0.0)
        );
        let err = c
            .unary(named(num(1), "Nope"), "/test.Svc/Nope", Codec::default())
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
        let mut req = named(num(0), "Sleep");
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
            .server_streaming(
                named(num(0), "Forever"),
                "/test.Svc/Forever",
                Codec::default(),
            )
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
            .unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        one_call(&metrics, "test.Svc/Echo", "UNAVAILABLE").await;
        // It never got a stream: nothing sent.
        assert_eq!(sizes(&metrics, "test.Svc/Echo", "UNAVAILABLE"), (0.0, 0.0));
        c.inner().inner().close();
    });
}

/// A stream the server refuses is retried transparently: two attempts, the
/// first ended `UNAVAILABLE` after sending the request, one call.
#[test]
fn a_transparent_retry_is_a_second_attempt() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let addr = refuse_first().await;
        let c = client(&metrics, addr);
        let reply = c
            .unary(named(num(300), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 300);
        let ok = ended("test.Svc/Echo", "OK");
        let refused = ended("test.Svc/Echo", "UNAVAILABLE");
        let (ok, refused) = (refs(&ok), refs(&refused));
        let (calls, call_seconds) = metrics.settle(CALL, &ok, 1).await;
        assert_eq!(calls, 1);
        assert!(metrics.matching(CALL, &refused).is_empty());
        assert_eq!(
            metrics.counter(
                STARTED,
                &[("grpc.method", "test.Svc/Echo"), ("grpc.target", RECORDED)]
            ),
            2
        );
        let (first, first_seconds) = metrics.histogram(ATTEMPT, &refused);
        let (second, second_seconds) = metrics.histogram(ATTEMPT, &ok);
        assert_eq!((first, second), (1, 1));
        assert!(first_seconds + second_seconds <= call_seconds + 1e-9);
        // `value: 300` is three bytes; the retry sends it again.
        assert_eq!(metrics.histogram(SENT, &refused), (1, 3.0));
        assert_eq!(metrics.histogram(RCVD, &refused), (1, 0.0));
        assert_eq!(metrics.histogram(SENT, &ok), (1, 3.0));
        assert_eq!(metrics.histogram(RCVD, &ok), (1, 3.0));
        c.inner().inner().close();
    });
}

/// With compression, the sizes are the compressed bytes.
#[test]
fn sizes_are_compressed_bytes() {
    use grpc_compio::codec::CompressionEncoding;

    rt::test(|| async {
        let metrics = Metrics::new();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr).send_compressed(CompressionEncoding::Gzip);
        let input = futures_util::stream::iter((0..2000).map(|_| num(1)));
        c.client_streaming(named(input, "Sum"), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        one_call(&metrics, "test.Svc/Sum", "OK").await;
        let (sent, _) = sizes(&metrics, "test.Svc/Sum", "OK");
        // 2000 messages of 2 bytes would be 4000; each gzip stream is
        // larger than its two bytes, so more shows these are compressed.
        assert!(sent > 4000.0, "{sent}");
        c.inner().inner().close();
        server.shutdown().await;
    });
}
