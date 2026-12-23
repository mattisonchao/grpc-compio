//! `OtelObserver::client`: A66's client metrics for each kind of call, for calls
//! that fail, run past their deadline, are cancelled or never connect;
//! A78's split of a call into attempts (a transparent retry); and A96's
//! retry metrics. Runs on compio and on compio-sim.

#[path = "../../../crates/grpc-compio-otel/tests/common/mod.rs"]
mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::server::Server;
use grpc_compio::{Code, GrpcMethod, Request, rt};
use grpc_compio_otel::OtelObserver;

const STARTED: &str = "grpc.client.attempt.started";
const ATTEMPT: &str = "grpc.client.attempt.duration";
const SENT: &str = "grpc.client.attempt.sent_total_compressed_message_size";
const RCVD: &str = "grpc.client.attempt.rcvd_total_compressed_message_size";
const CALL: &str = "grpc.client.call.duration";
/// The target given, and as recorded (canonical: with a scheme).
const TARGET: &str = "test-target";
const RECORDED: &str = "dns:///test-target";

fn client(metrics: &Metrics, addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(
        endpoint
            .connect_lazy()
            .observer(OtelObserver::client(metrics.provider(), TARGET)),
    )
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
    // The same duration in two histograms; read as a difference from what
    // earlier tests recorded, so equal up to rounding.
    let (attempts, attempt_seconds) = metrics.histogram(ATTEMPT, &attrs);
    assert_eq!(attempts, 1, "{name}");
    assert!(
        (attempt_seconds - seconds).abs() < 1e-9,
        "{name}: {attempt_seconds} vs {seconds}"
    );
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
        let metrics = Metrics::shared();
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
        c.inner().close();
        server.shutdown().await;
    });
}

/// Every instrument has A66's unit, and the attributes it names.
#[test]
fn units_and_attributes() {
    rt::test(|| async {
        let metrics = Metrics::shared();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn generic_calls_are_other_unless_asked() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        one_call(&metrics, "other", "OK").await;

        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let all =
            Client::new(endpoint.connect_lazy().observer(
                OtelObserver::client(metrics.provider(), TARGET).record_all_methods(true),
            ));
        all.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        one_call(&metrics, "test.Svc/Echo", "OK").await;
        c.inner().close();
        all.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn targets_are_canonical() {
    let metrics = Metrics::shared();
    let provider = metrics.provider();
    assert_eq!(
        OtelObserver::client(provider, TARGET).target(),
        Some(RECORDED)
    );
    assert_eq!(
        OtelObserver::client(provider, "xds:///svc").target(),
        Some("xds:///svc")
    );
    assert_eq!(OtelObserver::new(provider).target(), None);
}

#[test]
fn errors() {
    rt::test(|| async {
        let metrics = Metrics::shared();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let c = client(&metrics, server.addr);
        // Connect first: the deadline is about the call, and a dial that
        // outlasts it under load would end the call before its attempt
        // started, with no attempt metrics.
        c.inner().ready().await.unwrap();
        let mut req = named(num(0), "Sleep");
        req.set_timeout(Duration::from_millis(50));
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let seconds = one_call(&metrics, "test.Svc/Sleep", "DEADLINE_EXCEEDED").await;
        assert!(seconds >= 0.05, "{seconds}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn cancelled_by_dropping_the_call() {
    rt::test(|| async {
        let metrics = Metrics::shared();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn unavailable_when_nothing_listens() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        // Nothing listens there (a port bound and closed again could be
        // another test's server by the time it is dialed, #188).
        let addr = rt::nothing_listens();
        let c = client(&metrics, addr);
        let err = c
            .unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        one_call(&metrics, "test.Svc/Echo", "UNAVAILABLE").await;
        // It never got a stream: nothing sent.
        assert_eq!(sizes(&metrics, "test.Svc/Echo", "UNAVAILABLE"), (0.0, 0.0));
        c.inner().close();
    });
}

/// A stream the server refuses is retried transparently: two attempts, the
/// first ended `UNAVAILABLE` after sending the request, one call.
#[test]
fn a_transparent_retry_is_a_second_attempt() {
    rt::test(|| async {
        let metrics = Metrics::shared();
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
        c.inner().close();
    });
}

/// With compression, the sizes are the compressed bytes.
#[test]
fn sizes_are_compressed_bytes() {
    use grpc_compio::codec::CompressionEncoding;

    rt::test(|| async {
        let metrics = Metrics::shared();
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
        c.inner().close();
        server.shutdown().await;
    });
}

const RETRIES: &str = "grpc.client.call.retries";
const TRANSPARENT: &str = "grpc.client.call.transparent_retries";
const HEDGES: &str = "grpc.client.call.hedges";
const DELAY: &str = "grpc.client.call.retry_delay";
const RETRY_METRICS: [&str; 4] = [RETRIES, TRANSPARENT, HEDGES, DELAY];

/// A client of `addr` whose `test.Svc/Fail` has `policy` (a `retryPolicy`
/// or `hedgingPolicy`), recording A96's instruments too.
fn retrying_client(metrics: &Metrics, addr: SocketAddr, policy: &str) -> Client<Channel> {
    let config = format!(
        r#"{{"methodConfig": [{{"name": [{{"service": "test.Svc", "method": "Fail"}}], {policy}}}]}}"#
    ).parse::<grpc_compio::client::service_config::ServiceConfig>()
    .unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .service_config(config);
    Client::new(
        endpoint.connect_lazy().observer(
            OtelObserver::client(metrics.provider(), TARGET).enable_metrics(RETRY_METRICS),
        ),
    )
}

fn per_call(name: &str) -> [(&'static str, &str); 2] {
    [("grpc.method", name), ("grpc.target", RECORDED)]
}

/// gRFC A96: a call with two retries records 2, and its delay is the
/// backoff it waited out; no transparent retries or hedges are recorded.
#[test]
fn retries_and_their_delay() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let c = retrying_client(
            &metrics,
            server.addr,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.05s",
                "maxBackoff": "1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["INVALID_ARGUMENT"]}"#,
        );
        let err = c
            .unary(named(num(1), "Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        let fail = per_call("test.Svc/Fail");
        let (calls, call_seconds) = metrics
            .settle(CALL, &refs(&ended("test.Svc/Fail", "INVALID_ARGUMENT")), 1)
            .await;
        assert_eq!(calls, 1);
        assert_eq!(metrics.histogram(RETRIES, &fail), (1, 2.0));
        assert_eq!(metrics.unit(RETRIES), "{retry}");
        assert!(metrics.points(TRANSPARENT).is_empty());
        assert!(metrics.points(HEDGES).is_empty());
        // Backoffs of about 50 ms, then about 100 ms (±20 %), within the
        // call.
        let (n, delay) = metrics.histogram(DELAY, &fail);
        assert_eq!(n, 1);
        assert!(
            (0.12..=call_seconds).contains(&delay),
            "{delay} of {call_seconds}"
        );
        assert_eq!(
            metrics.counter(STARTED, &fail),
            3,
            "three attempts, two of them retries"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

/// gRFC A96: a call without retries records no counts and a zero delay;
/// the instruments carry only `grpc.method` and `grpc.target`, with A96's
/// units.
#[test]
fn a_call_without_retries() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let c = retrying_client(
            &metrics,
            server.addr,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.05s",
                "maxBackoff": "1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE"]}"#,
        );
        c.unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        // Not retryable: fails at once.
        c.unary(named(num(1), "Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        metrics
            .settle(CALL, &refs(&ended("test.Svc/Fail", "INVALID_ARGUMENT")), 1)
            .await;
        for name in [RETRIES, TRANSPARENT, HEDGES] {
            assert!(metrics.points(name).is_empty(), "{name}");
        }
        for method in ["test.Svc/Echo", "test.Svc/Fail"] {
            assert_eq!(metrics.histogram(DELAY, &per_call(method)), (1, 0.0));
        }
        let keys: Vec<Vec<String>> = metrics
            .points(DELAY)
            .into_iter()
            .map(|p| p.attributes.into_iter().map(|(k, _)| k).collect())
            .collect();
        assert_eq!(keys, [["grpc.method", "grpc.target"]; 2]);
        assert_eq!(metrics.unit(DELAY), "s");
        c.inner().close();
        server.shutdown().await;
    });
}

/// gRFC A96: a transparent retry is counted apart from retries.
#[test]
fn transparent_retries_are_their_own() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let addr = refuse_first().await;
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let c = Client::new(endpoint.connect_lazy().observer(
            OtelObserver::client(metrics.provider(), TARGET).enable_metrics(RETRY_METRICS),
        ));
        c.unary(named(num(300), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let echo = per_call("test.Svc/Echo");
        metrics
            .settle(CALL, &refs(&ended("test.Svc/Echo", "OK")), 1)
            .await;
        assert_eq!(metrics.histogram(TRANSPARENT, &echo), (1, 1.0));
        assert!(metrics.points(RETRIES).is_empty());
        assert!(metrics.points(HEDGES).is_empty());
        // The retry starts as the refusal arrives.
        assert_eq!(metrics.histogram(DELAY, &echo), (1, 0.0));
        assert_eq!(metrics.unit(TRANSPARENT), "{transparent_retry}");
        c.inner().close();
    });
}

/// gRFC A96: hedged attempts are hedges, not retries.
#[test]
fn hedges_are_their_own() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let c = retrying_client(
            &metrics,
            server.addr,
            r#""hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "1s",
                "nonFatalStatusCodes": ["INVALID_ARGUMENT"]}"#,
        );
        // Each failure sends the next hedge at once.
        c.unary(named(num(1), "Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        let fail = per_call("test.Svc/Fail");
        metrics
            .settle(CALL, &refs(&ended("test.Svc/Fail", "INVALID_ARGUMENT")), 1)
            .await;
        assert_eq!(metrics.histogram(HEDGES, &fail), (1, 2.0));
        assert!(metrics.points(RETRIES).is_empty());
        assert!(metrics.points(TRANSPARENT).is_empty());
        assert_eq!(metrics.unit(HEDGES), "{hedge}");
        c.inner().close();
        server.shutdown().await;
    });
}

/// A96's instruments are off unless named.
#[test]
fn retry_metrics_are_off_by_default() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let addr = refuse_first().await;
        let c = client(&metrics, addr);
        c.unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        metrics
            .settle(CALL, &refs(&ended("test.Svc/Echo", "OK")), 1)
            .await;
        for name in RETRY_METRICS {
            assert!(metrics.points(name).is_empty(), "{name}");
        }
        c.inner().close();
    });
}

/// A call dropped by its caller while it is still opening (waiting for a
/// connection) counted its attempt as started; it also records the attempt
/// and the call as ended.
#[test]
fn a_call_dropped_while_opening_still_ends() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        // Nothing listens there (see `unavailable_when_nothing_listens`).
        let addr = rt::nothing_listens();
        let c = client(&metrics, addr);
        let mut request = named(num(1), "Echo");
        request.set_wait_for_ready(true);
        let call = c.unary(request, "/test.Svc/Echo", Codec::default());
        assert!(rt::timeout(Duration::from_millis(200), call).await.is_err());
        let started = metrics.counter(
            STARTED,
            &[("grpc.method", "test.Svc/Echo"), ("grpc.target", RECORDED)],
        );
        let ended = metrics.points(ATTEMPT).len();
        let calls = metrics.points(CALL).len();
        assert_eq!(started, 1);
        assert_eq!(
            (ended, calls),
            (1, 1),
            "the attempt started but never ended"
        );
        c.inner().close();
    });
}

/// Unknown metric and label names change nothing, and the retry counts
/// are recorded without the delay when only they are enabled.
#[test]
fn retries_without_the_delay_and_unknown_names() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let config = r#"{"methodConfig": [{"name": [{"service": "test.Svc", "method": "Fail"}],
            "retryPolicy": {"maxAttempts": 2, "initialBackoff": "0.01s", "maxBackoff": "1s",
            "backoffMultiplier": 2, "retryableStatusCodes": ["INVALID_ARGUMENT"]}}]}"#
            .parse::<grpc_compio::client::service_config::ServiceConfig>()
            .unwrap();
        let observer = OtelObserver::client(metrics.provider(), TARGET)
            .enable_metrics([RETRIES, "grpc.client.call.unknown"])
            .optional_labels(["grpc.unknown.label"]);
        let c = Client::new(
            Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .service_config(config)
                .connect_lazy()
                .observer(observer),
        );
        c.unary(named(num(1), "Fail"), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        metrics
            .settle(CALL, &refs(&ended("test.Svc/Fail", "INVALID_ARGUMENT")), 1)
            .await;
        assert_eq!(
            metrics.histogram(RETRIES, &per_call("test.Svc/Fail")),
            (1, 1.0)
        );
        assert!(metrics.points(DELAY).is_empty());
        assert!(
            metrics
                .points(ATTEMPT)
                .iter()
                .all(|p| p.attributes.iter().all(|(k, _)| k != "grpc.unknown.label"))
        );
        c.inner().close();
        server.shutdown().await;
    });
}

/// gRFC A108: the application's label of a call, on every client call,
/// attempt and retry metric when asked for; empty for a call without one,
/// and absent unless asked for.
#[test]
fn the_custom_label_of_a_call() {
    use grpc_compio::client::TelemetryLabel;

    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = start(Server::builder()).await;
        let config = r#"{"methodConfig": [{"name": [{"service": "test.Svc", "method": "Fail"}],
            "retryPolicy": {"maxAttempts": 2, "initialBackoff": "0.01s", "maxBackoff": "1s",
                "backoffMultiplier": 2, "retryableStatusCodes": ["INVALID_ARGUMENT"]}}]}"#
            .parse::<grpc_compio::client::service_config::ServiceConfig>()
            .unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .service_config(config);
        let observer = OtelObserver::client(metrics.provider(), TARGET)
            .enable_metrics(RETRY_METRICS)
            .optional_labels(["grpc.client.call.custom"]);
        let c = Client::new(endpoint.connect_lazy().observer(observer));
        let mut request = named(num(1), "Fail");
        request
            .extensions_mut()
            .insert(TelemetryLabel::new("checkout"));
        c.unary(request, "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        let custom = [
            ("grpc.method", "test.Svc/Fail"),
            ("grpc.client.call.custom", "checkout"),
        ];
        metrics.settle(CALL, &custom, 1).await;
        assert_eq!(metrics.counter(STARTED, &custom), 2);
        assert_eq!(metrics.histogram(ATTEMPT, &custom).0, 2);
        assert_eq!(metrics.histogram(SENT, &custom).0, 2);
        assert_eq!(metrics.histogram(RCVD, &custom).0, 2);
        assert_eq!(metrics.histogram(RETRIES, &custom), (1, 1.0));
        assert_eq!(metrics.histogram(DELAY, &custom).0, 1);

        // No label: empty.
        c.unary(named(num(1), "Echo"), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let empty = [
            ("grpc.method", "test.Svc/Echo"),
            ("grpc.client.call.custom", ""),
        ];
        metrics.settle(CALL, &empty, 1).await;
        assert_eq!(metrics.counter(STARTED, &empty), 1);
        c.inner().close();

        // Not asked for: not recorded. A pipeline read from here on.
        drop(metrics);
        let plain = Metrics::shared();
        let c = client(&plain, server.addr);
        let mut request = named(num(1), "Echo");
        request.extensions_mut().insert(TelemetryLabel::new("x"));
        c.unary(request, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        plain
            .settle(CALL, &[("grpc.method", "test.Svc/Echo")], 1)
            .await;
        assert!(
            plain.points(CALL)[0]
                .attributes
                .iter()
                .all(|(k, _)| k != "grpc.client.call.custom")
        );
        c.inner().close();
        server.shutdown().await;
    });
}
