//! grpc-compio's client against its server: every call kind, metadata,
//! deadlines, cancellation, wait-for-ready and reconnects. Runs on compio
//! and on compio-sim.

use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone, Default)]
struct Svc {
    dropped: Rc<Cell<bool>>,
}

struct Guard(Rc<Cell<bool>>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req| async move {
                    let tag = req.metadata().get("x-tag").cloned();
                    let mut resp = Response::new(req.into_inner());
                    if let Some(tag) = tag {
                        resp.metadata_mut().insert("x-tag", tag);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Svc/Details" => {
                // Fails with the bytes of the request's `x-blob-bin` as the
                // status details, and echoes them in the trailers.
                grpc.unary(call, |req| async move {
                    let blob = req
                        .metadata()
                        .get_bin("x-blob-bin")
                        .map(|v| v.to_bytes().unwrap())
                        .unwrap_or_default();
                    let mut s = Status::with_details(
                        Code::FailedPrecondition,
                        "see the details",
                        blob.clone(),
                    );
                    s.metadata_mut()
                        .insert_bin("x-blob-bin", MetadataValue::from_bytes(&blob));
                    Err::<Response<Num>, _>(s)
                })
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    let mut s = Status::invalid_argument("bad value");
                    s.metadata_mut()
                        .insert("x-why", MetadataValue::from_static("because"));
                    Err::<Response<Num>, _>(s)
                })
                .await
            }
            "/test.Svc/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let mut sum = 0;
                    while let Some(n) = s.message().await? {
                        sum += n.value;
                    }
                    Ok(Response::new(num(sum)))
                })
                .await
            }
            // Answers with the first message, without reading the rest.
            "/test.Svc/FirstOf" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    Ok(Response::new(s.message().await?.unwrap_or_default()))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let mut items: Vec<Result<Num, Status>> =
                        (0..n.abs()).map(|i| Ok(num(i))).collect();
                    if n < 0 {
                        items.push(Err(Status::aborted("stopped")));
                    }
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            // Answers with the first message, without reading the rest.
            "/test.Svc/First" => {
                grpc.streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let first = s.message().await?.unwrap_or_default();
                    Ok(Response::new(futures_util::stream::iter([Ok(first)])))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                let guard = Guard(self.dropped.clone());
                grpc.unary(call, |_req| async move {
                    let _guard = guard;
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Svc/Forever" => {
                let guard = Guard(self.dropped.clone());
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold((0, guard), |(i, g)| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(num(i)), (i + 1, g)))
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

#[test]
fn unary_with_metadata_both_ways() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.metadata().get("x-tag").unwrap(), "abc");
        assert_eq!(resp.into_inner().value, 7);
        server.shutdown().await;
    });
}

#[test]
fn error_status_with_metadata() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), "bad value");
        assert_eq!(err.metadata().get("x-why").unwrap(), "because");
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        server.shutdown().await;
    });
}

#[test]
fn client_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=10).map(num));
        let resp = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 55);
        server.shutdown().await;
    });
}

/// A server may answer a client-streaming call before the request ends.
/// The call returns that answer at once, and stops sending: the request
/// stream, which would never end, is dropped.
#[test]
fn client_streaming_returns_an_answer_sent_before_the_request_ends() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let dropped = Rc::new(Cell::new(false));
        let guard = Guard(dropped.clone());
        let rest = futures_util::stream::pending::<Num>().map(move |n| {
            let _guard = &guard;
            n
        });
        let input = futures_util::stream::once(async { num(7) }).chain(rest);
        let call = c.client_streaming(Request::new(input), "/test.Svc/FirstOf", Codec::default());
        let resp = rt::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call returns the server's answer")
            .unwrap();
        assert_eq!(resp.into_inner().value, 7);
        assert!(dropped.get(), "the request stream is dropped");
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_with_trailing_error() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(4)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2, 3]);
        let resp = c
            .server_streaming(Request::new(num(-2)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        assert_eq!(s.message().await.unwrap_err().code(), Code::Aborted);
        server.shutdown().await;
    });
}

#[test]
fn bidirectional_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=50).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = Vec::new();
        while let Some(n) = s.message().await.unwrap() {
            got.push(n.value);
        }
        assert_eq!(got, (1..=50).map(|i| i * 2).collect::<Vec<_>>());
        server.shutdown().await;
    });
}

#[test]
fn every_call_kind_names_the_server() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let unary = c
            .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(unary.remote_addr(), Some(server.addr));
        #[cfg(feature = "tls")]
        assert!(
            unary.peer_certs().is_none(),
            "plaintext has no certificates"
        );
        let input = futures_util::stream::iter((1..=3).map(num));
        let sum = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(sum.remote_addr(), Some(server.addr));
        let count = c
            .server_streaming(Request::new(num(2)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(count.remote_addr(), Some(server.addr));
        let input = futures_util::stream::iter((1..=3).map(num));
        let double = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        assert_eq!(double.remote_addr(), Some(server.addr));
        // A wrapper around the channel sees it on the call itself.
        let stream = GrpcService::call(
            &client_channel(server.addr),
            "/test.Svc/Echo",
            Request::new(()),
            usize::MAX,
        )
        .await
        .unwrap();
        assert_eq!(stream.remote_addr(), Some(server.addr));
        drop((count, double, stream));
        // A response made by hand has none.
        assert_eq!(Response::new(()).remote_addr(), None);
        server.shutdown().await;
    });
}

fn client_channel(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
}

#[test]
fn binary_metadata_and_status_details_cross_the_wire() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        // Bytes that aren't text, as a google.rpc.Status would be.
        let blob: Vec<u8> = (0..=255u8).rev().chain([0, 0, 10, 13]).collect();
        let mut req = Request::new(num(1));
        req.metadata_mut()
            .insert_bin("x-blob-bin", MetadataValue::from_bytes(&blob));
        let err = c
            .unary(req, "/test.Svc/Details", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(err.message(), "see the details");
        assert_eq!(err.details(), &blob[..], "grpc-status-details-bin");
        let echoed = err.metadata().get_bin("x-blob-bin").unwrap();
        assert_eq!(echoed.to_bytes().unwrap(), &blob[..], "binary trailers");
        server.shutdown().await;
    });
}

#[test]
fn closing_the_channel_cancels_its_calls() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let c = Client::new(channel.clone());
        let call = rt::spawn(async move {
            c.unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
                .await
        });
        rt::sleep(Duration::from_millis(100)).await;
        channel.close();
        let err = call.await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        // The server sees the call go away.
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.get(), "the handler was dropped");
        // The channel dials again for the next call.
        let c = Client::new(channel.clone());
        let resp = c
            .unary(Request::new(num(5)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 5);
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded_drops_server_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = client(server.addr);
        // Connect first: the deadline is about the call, and a dial that
        // outlasts it under load would end the call before the server saw
        // it.
        c.inner().ready().await.unwrap();
        let mut req = Request::new(num(0));
        req.set_timeout(Duration::from_millis(50));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_secs(5));
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.get(), "the server handler is dropped too");
        server.shutdown().await;
    });
}

#[test]
fn cancellation_handle_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(0));
        let handle = req.cancellation_handle();
        let canceller = rt::spawn(async move {
            rt::sleep(Duration::from_millis(50)).await;
            handle.cancel();
        });
        let start = rt::now();
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        assert!(rt::now() - start < Duration::from_secs(5));
        canceller.await.unwrap();
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            dropped.get(),
            "the stream is reset, so the server handler is dropped"
        );
        server.shutdown().await;
    });
}

#[test]
fn a_call_cancelled_before_it_starts_fails_at_once() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(1));
        req.cancellation_handle().cancel();
        let err = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn endpoint_timeout_is_the_default_deadline() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .timeout(Duration::from_millis(40));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        server.shutdown().await;
    });
}

// `Duration::MAX` means "never" for every timeout knob, on both sides: no
// `Instant + Duration` overflow panic (it once panicked on every call).
#[test]
fn duration_max_timeouts_mean_never() {
    rt::test(|| async {
        let builder = Server::builder()
            .timeout(Duration::MAX)
            .http2_keepalive_interval(Duration::MAX)
            .http2_keepalive_timeout(Duration::MAX)
            .max_connection_idle(Duration::MAX)
            .max_connection_age(Duration::MAX)
            .max_connection_age_grace(Duration::MAX)
            .handshake_timeout(Duration::MAX);
        let server = start(Svc::default(), builder).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .timeout(Duration::MAX)
            .connect_timeout(Duration::MAX)
            .idle_timeout(Duration::MAX)
            .http2_keep_alive_interval(Duration::MAX)
            .keep_alive_timeout(Duration::MAX)
            .connect_backoff(Duration::from_millis(10), 1.6, Duration::MAX);
        let c = Client::new(endpoint.connect_lazy());
        for _ in 0..2 {
            let mut req = Request::new(num(7));
            req.set_timeout(Duration::MAX);
            let resp = c
                .unary(req, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().value, 7);
        }
        server.shutdown().await;
    });
}

#[test]
fn dropping_response_stream_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.get(), "dropping the response resets the call");
        server.shutdown().await;
    });
}

async fn free_addr() -> SocketAddr {
    let l = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    l.local_addr().unwrap()
}

/// How many times a channel made by `endpoint` dials, in `window` after it
/// is asked to connect, to a listener that drops every connection at once.
async fn dials_in(endpoint: impl Fn(SocketAddr) -> Endpoint, window: Duration) -> usize {
    dials_answered_in(endpoint, window, b"").await
}

/// [`dials_in`], to a listener that reads the start of every connection,
/// writes `reply` and drops it, as a TLS server does to a plaintext client.
async fn dials_answered_in(
    endpoint: impl Fn(SocketAddr) -> Endpoint,
    window: Duration,
    reply: &'static [u8],
) -> usize {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let dials = Rc::new(Cell::new(0));
    let accepting = {
        let dials = dials.clone();
        rt::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                dials.set(dials.get() + 1);
                if !reply.is_empty() {
                    let mut head = [0u8; 5];
                    let _ = stream.read_exact(&mut head).await;
                    let _ = stream.write_all(reply).await;
                }
                drop(stream);
            }
        })
    };
    let channel = endpoint(addr).connect_lazy();
    channel.state(true);
    rt::sleep(window).await;
    let n = dials.get();
    drop(channel);
    drop(accepting);
    n
}

#[test]
fn failed_dials_back_off() {
    rt::test(|| async {
        let plain = |addr| Endpoint::from_shared(format!("http://{addr}")).unwrap();
        // gRPC's default: the first retry waits 1 s ± 20 %.
        let n = dials_in(plain, Duration::from_millis(700)).await;
        assert_eq!(n, 1, "no retry before the first backoff ends");
        // 50 ms, then 100 ms each: dials at about 0, 50, 150, 250, ...
        let fast = |addr| {
            plain(addr).connect_backoff(Duration::from_millis(50), 2.0, Duration::from_millis(100))
        };
        let n = dials_in(fast, Duration::from_millis(700)).await;
        assert!((4..=12).contains(&n), "{n} dials");
    });
}

/// A TLS alert, as a TLS server answers a plaintext client.
const TLS_ALERT: &[u8] = &[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x32];

/// A server that answers in something other than HTTP/2 (here a TLS
/// server's alert) and closes: a failed dial, which backs off, and calls
/// fail UNAVAILABLE.
#[test]
fn a_server_that_does_not_speak_http2_is_a_failed_dial() {
    rt::test(|| async {
        let plain = |addr| Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let n = dials_answered_in(plain, Duration::from_millis(700), TLS_ALERT).await;
        assert_eq!(n, 1, "no retry before the first backoff ends");

        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let _accepting = rt::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut head = [0u8; 5];
                let _ = stream.read_exact(&mut head).await;
                let _ = stream.write_all(TLS_ALERT).await;
            }
        });
        let err = client(addr)
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn no_server_is_unavailable() {
    rt::test(|| async {
        let addr = free_addr().await;
        let c = client(addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // In backoff now: fails fast with the same code.
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn wait_for_ready_waits_for_the_server() {
    rt::test(|| async {
        let addr = free_addr().await;
        let c = client(addr);
        // With a deadline and no server: DeadlineExceeded, not Unavailable.
        let mut req = Request::new(num(1));
        req.set_wait_for_ready(true);
        req.set_timeout(Duration::from_millis(300));
        let err = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        // A server that starts later is reached.
        let starter = rt::spawn(async move {
            rt::sleep(Duration::from_millis(200)).await;
            let listener = common::rebind(addr).await;
            let mut server = Server::builder();
            let stop = Trigger::default();
            let serving = rt::spawn(
                server
                    .add_service(Svc::default())
                    .serve_with_listener(listener, stop.clone().wait()),
            );
            (stop, serving)
        });
        let mut req = Request::new(num(5));
        req.set_wait_for_ready(true);
        req.set_timeout(Duration::from_secs(30));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 5);
        let (stop, serving) = starter.await.unwrap();
        c.inner().close();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn reconnects_after_the_server_restarts() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let addr = server.addr;
        let c = client(addr);
        let r = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await;
        assert_eq!(r.unwrap().into_inner().value, 1);
        c.inner().close();
        server.shutdown().await;
        // A new server on the same port.
        let listener = common::rebind(addr).await;
        let stop = Trigger::default();
        let mut builder = Server::builder();
        let serving = rt::spawn(
            builder
                .add_service(Svc::default())
                .serve_with_listener(listener, stop.clone().wait()),
        );
        let r = c
            .unary(Request::new(num(2)), "/test.Svc/Echo", Codec::default())
            .await;
        assert_eq!(r.unwrap().into_inner().value, 2);
        c.inner().close();
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn many_concurrent_calls_on_one_channel() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let mut calls = Vec::new();
        for i in 0..100 {
            let c = c.clone();
            calls.push(rt::spawn(async move {
                c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap()
                    .into_inner()
                    .value
            }));
        }
        for (i, call) in calls.into_iter().enumerate() {
            assert_eq!(call.await.unwrap(), i as i64);
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn connect_reports_failure() {
    rt::test(|| async {
        let addr = free_addr().await;
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        assert!(endpoint.connect().await.is_err());
        assert!(Endpoint::from_shared("http://").is_err());
        assert!(Endpoint::from_shared("ftp://example.com:1").is_err());
        // `https` needs the tls feature.
        assert_eq!(
            Endpoint::from_shared("https://example.com:1").is_ok(),
            cfg!(feature = "tls")
        );
    });
}

/// A request stream fed after the call has started: messages are pushed by
/// the test once `streaming()` has returned.
#[derive(Clone, Default)]
struct Feed(Rc<std::cell::RefCell<FeedState>>);

/// Queued messages, whether the feed is closed, and the waiting reader.
type FeedState = (
    std::collections::VecDeque<Num>,
    bool,
    Option<std::task::Waker>,
);

impl Feed {
    fn push(&self, n: Num) {
        let mut s = self.0.borrow_mut();
        s.0.push_back(n);
        if let Some(w) = s.2.take() {
            w.wake();
        }
    }

    fn close(&self) {
        let mut s = self.0.borrow_mut();
        s.1 = true;
        if let Some(w) = s.2.take() {
            w.wake();
        }
    }

    fn stream(&self) -> impl futures_util::Stream<Item = Num> + 'static {
        let feed = self.clone();
        futures_util::stream::poll_fn(move |cx| {
            let mut s = feed.0.borrow_mut();
            if let Some(n) = s.0.pop_front() {
                return std::task::Poll::Ready(Some(n));
            }
            if s.1 {
                return std::task::Poll::Ready(None);
            }
            s.2 = Some(cx.waker().clone());
            std::task::Poll::Pending
        })
    }
}

#[test]
fn bidi_call_returns_before_the_first_message() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let feed = Feed::default();
        // Nothing has been sent yet: the call must still return, because the
        // server sends its headers as soon as the handler returns.
        let resp = c
            .streaming(
                Request::new(feed.stream()),
                "/test.Svc/Double",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut s = resp.into_inner();
        for i in 1..=5 {
            feed.push(num(i));
            assert_eq!(s.message().await.unwrap().unwrap().value, i * 2);
        }
        feed.close();
        assert!(s.message().await.unwrap().is_none());
        server.shutdown().await;
    });
}

/// A server that answers a bidi call before the request has ended ends the
/// call. The task sending the request stops then, and drops the caller's
/// request stream, even while the caller still holds the response stream
/// and the request stream has nothing to send.
#[test]
fn an_answer_before_the_end_of_the_request_stops_an_idle_sender() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let dropped = Rc::new(Cell::new(false));
        let guard = Guard(dropped.clone());
        let rest = futures_util::stream::pending::<Num>().map(move |n| {
            let _guard = &guard;
            n
        });
        let input = futures_util::stream::once(async { num(7) }).chain(rest);
        let resp = c
            .streaming(Request::new(input), "/test.Svc/First", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().map(|n| n.value), Some(7));
        assert!(s.message().await.unwrap().is_none());
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.get(), "the request stream is dropped");
        let resp = c
            .unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 3);
        drop(s);
        server.shutdown().await;
    });
}
