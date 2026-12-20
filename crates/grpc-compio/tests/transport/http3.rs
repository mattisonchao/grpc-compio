//! grpc-compio's client against its server over HTTP/3: every call kind,
//! metadata, errors, deadlines, cancellation and flow control. On compio
//! and compio-sim.

use crate::certs;
use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::Trigger;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallHook, CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::{Certificate, ClientTlsConfig, Error, Identity, ServerTlsConfig};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
    #[prost(bytes = "vec", tag = "2")]
    pad: Vec<u8>,
}

fn num(value: i64) -> Num {
    Num {
        value,
        pad: Vec::new(),
    }
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone, Default)]
struct Svc {
    dropped: Rc<Cell<bool>>,
    /// A `/test.Svc/Slow` call is running.
    started: Rc<Cell<bool>>,
    /// What `/test.Svc/Gate` calls wait for.
    gate: Trigger,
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
            // Answers with the call's authority and path in metadata.
            "/test.Svc/Head" => {
                let authority = call.authority().unwrap_or("-").to_owned();
                let path = call.path_and_query().to_owned();
                grpc.unary(call, move |req| async move {
                    let mut resp = Response::new(req.into_inner());
                    let md = resp.metadata_mut();
                    md.insert("x-authority", authority.parse().unwrap());
                    md.insert("x-path", path.parse().unwrap());
                    Ok(resp)
                })
                .await
            }
            // Answers with `x-big` and `x-big-t` as long as `x-header-len`
            // and `x-trailer-len` ask.
            "/test.Svc/Big" => {
                grpc.unary(call, |req| async move {
                    let len = |key: &str| -> usize {
                        req.metadata()
                            .get(key)
                            .and_then(|v| v.to_str().ok()?.parse().ok())
                            .unwrap_or(0)
                    };
                    let (header, trailer) = (len("x-header-len"), len("x-trailer-len"));
                    let mut resp = Response::new(req.into_inner());
                    if header > 0 {
                        resp.metadata_mut()
                            .insert("x-big", "v".repeat(header).parse().unwrap());
                    }
                    if trailer > 0 {
                        let mut trailers = grpc_compio::metadata::MetadataMap::new();
                        trailers.insert("x-big-t", "v".repeat(trailer).parse().unwrap());
                        resp.set_trailers(trailers);
                    }
                    Ok(resp)
                })
                .await
            }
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
            "/test.Svc/First" => {
                grpc.streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let first = s.message().await?.unwrap_or_default();
                    Ok(Response::new(futures_util::stream::iter([Ok(first)])))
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
                    Ok(Response::new(s.map(|n| {
                        n.map(|n| Num {
                            value: n.value * 2,
                            pad: n.pad,
                        })
                    })))
                })
                .await
            }
            "/test.Svc/Peers" => {
                grpc.unary(call, |req| async move {
                    let peers = req.peer_certs().map_or(0, |certs| certs.len());
                    Ok(Response::new(num(peers as i64)))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                let guard = Guard(self.dropped.clone());
                let started = self.started.clone();
                grpc.unary(call, |_req| async move {
                    let _guard = guard;
                    started.set(true);
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Svc/Gate" => {
                let (started, gate) = (self.started.clone(), self.gate.clone());
                grpc.unary(call, |req| async move {
                    started.set(true);
                    gate.wait().await;
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Svc/Slow" => {
                let started = self.started.clone();
                grpc.unary(call, |req| async move {
                    started.set(true);
                    rt::sleep(Duration::from_millis(100)).await;
                    let len = usize::try_from(req.into_inner().value).unwrap();
                    Ok(Response::new(Num {
                        value: 0,
                        pad: vec![7; len],
                    }))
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

struct Running {
    addr: SocketAddr,
    client_tls: ClientTlsConfig,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("https://{}", self.addr))
            .unwrap()
            .http3(true)
            .tls_config(self.client_tls.clone())
            .unwrap()
    }

    fn client(&self) -> Client<Channel> {
        Client::new(self.endpoint().connect_lazy())
    }
}

async fn start(svc: Svc, server: Server) -> Running {
    let pki = certs::Pki::new();
    start_tls(svc, server, pki.server(), pki.client()).await
}

async fn start_tls(
    svc: Svc,
    server: Server,
    server_tls: ServerTlsConfig,
    client_tls: ClientTlsConfig,
) -> Running {
    let stop = Trigger::default();
    let mut server = server.tls_config(server_tls).unwrap();
    let router = server.add_service(svc);
    // A std socket on compio; a simulated compio socket on compio-sim.
    #[cfg(not(compio_sim))]
    let (addr, serving) = {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let serving = rt::spawn(router.serve_http3_with_socket(socket, stop.clone().wait()));
        (addr, serving)
    };
    #[cfg(compio_sim)]
    let (addr, serving) = {
        let socket = compio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let serving = rt::spawn(router.serve_http3_with_compio_socket(socket, stop.clone().wait()));
        (addr, serving)
    };
    Running {
        addr,
        client_tls,
        stop,
        serving,
    }
}

/// Waits up to five seconds for `flag`: a loaded machine can take more than
/// one to see a reset and drop the handler.
async fn eventually(flag: &Cell<bool>) -> bool {
    for _ in 0..500 {
        if flag.get() {
            return true;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    flag.get()
}

#[test]
fn unary_with_metadata_both_ways() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.metadata().get("x-tag").unwrap(), "abc");
        assert_eq!(
            resp.remote_addr(),
            Some(server.addr),
            "QUIC knows the server"
        );
        assert!(resp.peer_certs().is_some(), "QUIC knows its certificates");
        assert_eq!(resp.into_inner().value, 7);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn handler_reads_authority_and_path() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c
            .unary(Request::new(num(1)), "/test.Svc/Head", Codec::default())
            .await
            .unwrap();
        let authority = server.addr.to_string();
        assert_eq!(
            resp.metadata().get("x-authority").unwrap(),
            authority.as_str()
        );
        assert_eq!(resp.metadata().get("x-path").unwrap(), "/test.Svc/Head");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn authority_overrides_reach_the_handler() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let head = |c: Client<Channel>, authority: Option<&'static str>| async move {
            let mut req = Request::new(num(1));
            if let Some(authority) = authority {
                req.set_authority(authority.parse().unwrap());
            }
            let resp = c.unary(req, "/test.Svc/Head", Codec::default()).await?;
            let seen = resp.metadata().get("x-authority").unwrap();
            Ok::<_, Status>(seen.to_str().unwrap().to_owned())
        };
        // The channel's default replaces the target's; QUIC still dials the
        // address and checks its certificate.
        let channel = server
            .endpoint()
            .authority("virtual.example".parse().unwrap())
            .connect_lazy();
        let c = Client::new(channel);
        assert_eq!(head(c.clone(), None).await.unwrap(), "virtual.example");
        // A call's own replaces both; the certificate is valid for it.
        assert_eq!(
            head(c.clone(), Some("localhost:8443")).await.unwrap(),
            "localhost:8443"
        );
        // One the certificate is not valid for fails before it is sent.
        let err = head(c.clone(), Some("other.example")).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn error_status_with_metadata() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::iter((1..=10).map(num));
        let resp = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 55);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_with_trailing_error() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn bidirectional_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        c.inner().close();
        server.shutdown().await;
    });
}

/// The request body's task queues the last message and the end of the
/// request while the caller waits for a response message: the queued sends
/// still go out.
#[test]
fn the_end_of_a_late_request_goes_out() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::once(async {
            rt::sleep(Duration::from_millis(200)).await;
            num(1)
        });
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let reply = rt::timeout(Duration::from_secs(5), s.message())
            .await
            .expect("the request's last message never went out")
            .unwrap();
        assert_eq!(reply.map(|n| n.value), Some(2));
        assert!(s.message().await.unwrap().is_none());
        c.inner().close();
        server.shutdown().await;
    });
}

/// As `the_end_of_a_late_request_goes_out`, with the response read by a
/// spawned task, which runs only when woken. Nothing else wakes the reader
/// here: the server has sent the response head and waits for the request,
/// and QUIC wakes a stream's reader only for that stream's data. So the
/// request's last message must go out on its own.
#[test]
fn a_spawned_reader_sends_the_end_of_a_late_request() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let reading = rt::spawn({
            let c = c.clone();
            async move {
                let input = futures_util::stream::once(async {
                    rt::sleep(Duration::from_millis(100)).await;
                    num(1)
                });
                let resp = c
                    .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
                    .await
                    .unwrap();
                let mut s = resp.into_inner();
                let reply = rt::timeout(Duration::from_secs(2), s.message())
                    .await
                    .expect("the request's last message never went out")
                    .unwrap();
                assert_eq!(reply.map(|n| n.value), Some(2));
                assert!(s.message().await.unwrap().is_none());
            }
        });
        reading.await.expect("the reading task panicked");
        c.inner().close();
        server.shutdown().await;
    });
}

/// A streaming response's headers go out before the first request message:
/// a client may wait for them before it sends one.
#[test]
fn response_headers_before_the_first_message() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::once(async {
            rt::sleep(Duration::from_secs(1)).await;
            num(1)
        });
        let resp = rt::timeout(
            Duration::from_millis(500),
            c.streaming(Request::new(input), "/test.Svc/Double", Codec::default()),
        )
        .await
        .expect("the response headers waited for a request message")
        .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 2);
        assert!(s.message().await.unwrap().is_none());
        c.inner().close();
        server.shutdown().await;
    });
}

/// Each request goes out only after the answer to the one before: the
/// server must send a response while its handler waits for the next
/// request (found by grpc-dotnet's ping_pong interop case).
#[test]
fn ping_pong_one_message_at_a_time() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        // A request stream the test feeds by hand: (queued, ended, waker).
        type Feed = Rc<RefCell<(Vec<Num>, bool, Option<std::task::Waker>)>>;
        let feed: Feed = Rc::default();
        let push = |feed: &Feed, n: Option<Num>| {
            let mut f = feed.borrow_mut();
            match n {
                Some(n) => f.0.push(n),
                None => f.1 = true,
            }
            if let Some(w) = f.2.take() {
                w.wake();
            }
        };
        let input = futures_util::stream::poll_fn({
            let feed = feed.clone();
            move |cx| {
                let mut f = feed.borrow_mut();
                if !f.0.is_empty() {
                    return std::task::Poll::Ready(Some(f.0.remove(0)));
                }
                if f.1 {
                    return std::task::Poll::Ready(None);
                }
                f.2 = Some(cx.waker().clone());
                std::task::Poll::Pending
            }
        });
        push(&feed, Some(num(1)));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        for i in 1..=5 {
            let reply = rt::timeout(Duration::from_secs(5), s.message())
                .await
                .expect("an answer before the next request")
                .unwrap()
                .unwrap();
            assert_eq!(reply.value, i * 2);
            if i < 5 {
                push(&feed, Some(num(i + 1)));
            }
        }
        push(&feed, None);
        assert!(s.message().await.unwrap().is_none());
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn messages_larger_than_the_windows() {
    rt::test(|| async {
        // 64 KiB windows each way, 300 KiB messages.
        let server = start(
            Svc::default(),
            Server::builder()
                .initial_stream_window_size(64 * 1024)
                .initial_connection_window_size(256 * 1024),
        )
        .await;
        let endpoint = server
            .endpoint()
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(256 * 1024);
        let c = Client::new(endpoint.connect_lazy());
        let big = |i| Num {
            value: i,
            pad: vec![i as u8; 300 * 1024],
        };
        let input = futures_util::stream::iter((1..=8).map(big));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = 0;
        while let Some(n) = s.message().await.unwrap() {
            got += 1;
            assert_eq!(n.value, got * 2);
            assert_eq!(n.pad, vec![got as u8; 300 * 1024]);
        }
        assert_eq!(got, 8);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn many_concurrent_calls_on_one_connection() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let calls = (0..64).map(|i| {
            let c = c.clone();
            async move {
                c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap()
                    .into_inner()
                    .value
            }
        });
        let got = futures_util::future::join_all(calls).await;
        assert_eq!(got, (0..64).collect::<Vec<_>>());
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded_drops_server_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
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
        assert!(
            eventually(&dropped).await,
            "the server handler is dropped too"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn dropping_response_stream_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        assert!(
            eventually(&dropped).await,
            "dropping the response resets the call"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

/// The codes the server's calls ended with.
#[derive(Clone, Default)]
struct Ends(std::sync::Arc<std::sync::Mutex<Vec<Code>>>);

struct EndSpan(Ends);

impl CallObserver for Ends {
    type Span = EndSpan;

    fn on_start(&self, _call: &CallInfo<'_>) -> EndSpan {
        EndSpan(self.clone())
    }
}

impl CallSpan for EndSpan {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.0.0.lock().unwrap().push(status.code());
    }
}

/// A unary call the client abandons once its whole request has gone out:
/// the client stops the response stream, and the server cancels the idle
/// handler at once, as over HTTP/2, rather than at the call's deadline.
#[test]
fn abandoning_a_unary_call_cancels_its_idle_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let (dropped, started) = (svc.dropped.clone(), svc.started.clone());
        let ends = Ends::default();
        let server = start(svc, Server::builder().observer(ends.clone())).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        {
            let call =
                std::pin::pin!(c.unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default()));
            let running = std::pin::pin!(async {
                while !started.get() {
                    rt::sleep(Duration::from_millis(5)).await;
                }
                // Long enough for the end of the request to arrive too.
                rt::sleep(Duration::from_millis(100)).await;
            });
            if let futures_util::future::Either::Left(_) =
                futures_util::future::select(call, running).await
            {
                panic!("the call ended on its own");
            }
        }
        // The call is dropped; its handler is asleep for an hour.
        let abandoned = rt::now();
        while !dropped.get() && rt::now() - abandoned < Duration::from_secs(1) {
            rt::sleep(Duration::from_millis(5)).await;
        }
        assert!(dropped.get(), "the handler is cancelled within 1 s");
        while ends.0.lock().unwrap().is_empty() && rt::now() - abandoned < Duration::from_secs(1) {
            rt::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(*ends.0.lock().unwrap(), [Code::Cancelled]);
        c.inner().close();
        server.shutdown().await;
    });
}

/// A server that answers a bidi call before the request has ended stops
/// the request (STOP_SENDING) while the client has nothing to send, and
/// QUIC tells only a send in flight about it. The call ends with the
/// response instead: the task sending the request stops and drops the
/// request stream, and the connection takes the next call once the stop
/// has arrived.
#[test]
fn an_answer_before_the_end_of_the_request_ends_an_idle_sender() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        let all = async {
            let first = s.message().await.unwrap().map(|n| n.value);
            (first, s.message().await.unwrap().is_none())
        };
        let answer = rt::timeout(Duration::from_secs(5), all)
            .await
            .expect("the call ends with the server's answer");
        assert_eq!(answer, (Some(7), true));
        assert!(
            eventually(&dropped).await,
            "the request's stream is dropped"
        );
        // Past the server's drain of the request, so its STOP_SENDING has
        // arrived.
        rt::sleep(Duration::from_millis(1500)).await;
        let resp = c
            .unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 3);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn closing_the_channel_cancels_calls() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        let channel = c.inner().clone();
        let closer = rt::spawn(async move {
            rt::sleep(Duration::from_millis(50)).await;
            channel.close();
        });
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        closer.await.unwrap();
        // The server sees the connection go, and drops the handler.
        assert!(eventually(&dropped).await);
        server.shutdown().await;
    });
}

#[test]
fn graceful_shutdown_lets_calls_finish() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(3)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        server.stop.fire();
        let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2]);
        server.serving.await.unwrap().unwrap();
        c.inner().close();
    });
}

/// A call in flight when the shutdown starts gets all of its response, even
/// when QUIC is still sending it after the call has ended: the server
/// doesn't close the connection under it.
#[test]
fn shutdown_delivers_the_tail_of_the_last_response() {
    rt::test(|| async {
        const LEN: usize = 3 << 20;
        let svc = Svc::default();
        let started = svc.started.clone();
        // Windows wide enough that QUIC takes the whole response at once.
        let (stream, connection): (u32, u32) = (8 << 20, 16 << 20);
        let server = start(
            svc,
            Server::builder()
                .initial_stream_window_size(stream)
                .initial_connection_window_size(connection),
        )
        .await;
        let endpoint = server
            .endpoint()
            .initial_stream_window_size(stream)
            .initial_connection_window_size(connection);
        let c = Client::new(endpoint.connect_lazy());
        let call = rt::spawn({
            let c = c.clone();
            async move {
                c.unary(
                    Request::new(num(LEN as i64)),
                    "/test.Svc/Slow",
                    Codec::default(),
                )
                .await
            }
        });
        assert!(eventually(&started).await, "the call never started");
        server.stop.fire();
        let reply = rt::timeout(Duration::from_secs(10), call)
            .await
            .expect("no response in 10 s")
            .unwrap()
            .expect("the response was cut off");
        assert_eq!(reply.into_inner().pad.len(), LEN);
        server.serving.await.unwrap().unwrap();
        c.inner().close();
    });
}

#[test]
fn no_server_is_unavailable() {
    rt::test(|| async {
        let client_tls = certs::Pki::new().client();
        // A port nothing is bound to.
        #[cfg(not(compio_sim))]
        let port = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        #[cfg(compio_sim)]
        let port = compio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let endpoint = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
            .unwrap()
            .http3(true)
            .tls_config(client_tls)
            .unwrap()
            .connect_timeout(Duration::from_millis(500));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn untrusted_server_is_unavailable() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        // A client that trusts another certificate.
        let other = certs::Pki::new().client();
        let endpoint = server
            .endpoint()
            .tls_config(other)
            .unwrap()
            .connect_timeout(Duration::from_secs(5));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn a_server_without_tls_is_refused() {
    rt::test(|| async {
        let mut server = Server::builder();
        let router = server.add_service(Svc::default());
        #[cfg(not(compio_sim))]
        let served = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            router
                .serve_http3_with_socket(socket, std::future::ready(()))
                .await
        };
        #[cfg(compio_sim)]
        let served = {
            let socket = compio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            router
                .serve_http3_with_compio_socket(socket, std::future::ready(()))
                .await
        };
        let err = served.unwrap_err();
        assert!(matches!(err, Error::Tls(_)), "{err:?}");
    });
}

#[test]
fn mutual_tls_gives_the_handler_the_peer_certs() {
    rt::test(|| async {
        let server_pki = certs::Pki::new();
        let client_pki = certs::Pki::new();
        let server_tls = server_pki
            .server()
            .client_ca_root(Certificate::from_pem(&client_pki.cert));
        let client_tls = server_pki
            .client()
            .identity(Identity::from_pem(&client_pki.cert, &client_pki.key));
        let server = start_tls(Svc::default(), Server::builder(), server_tls, client_tls).await;
        let c = server.client();
        let resp = c
            .unary(Request::new(num(0)), "/test.Svc/Peers", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 1);
        // Without a client certificate, the handshake fails.
        let endpoint = server
            .endpoint()
            .tls_config(server_pki.client())
            .unwrap()
            .connect_timeout(Duration::from_secs(5));
        let anonymous = Client::new(endpoint.connect_lazy());
        let err = anonymous
            .unary(Request::new(num(0)), "/test.Svc/Peers", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        c.inner().close();
        server.shutdown().await;
    });
}

/// Records how its call ended.
struct Ended(Rc<RefCell<Vec<Code>>>);

impl CallHook for Ended {
    fn on_end(&self, status: &mut Status) {
        self.0.borrow_mut().push(status.code());
    }
}

#[test]
fn on_end_sees_how_each_call_ended() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let channel = server.endpoint().connect_lazy();
        let ended = Rc::new(RefCell::new(Vec::new()));
        let record = |stream: &ClientStream| stream.hook(Ended(ended.clone()));
        let encoded = |n| Bytes::from(prost::Message::encode_to_vec(&num(n)));

        let echo = channel
            .call("/test.Svc/Echo", Request::new(()), usize::MAX)
            .await
            .unwrap();
        record(&echo);
        echo.send_message(encoded(3)).await.unwrap();
        echo.close_send();
        while echo.message().await.unwrap().is_some() {}

        let fail = channel
            .call("/test.Svc/Fail", Request::new(()), usize::MAX)
            .await
            .unwrap();
        record(&fail);
        fail.send_message(encoded(1)).await.unwrap();
        fail.close_send();
        assert!(fail.message().await.is_err());

        let forever = channel
            .call("/test.Svc/Forever", Request::new(()), usize::MAX)
            .await
            .unwrap();
        record(&forever);
        forever.send_message(encoded(0)).await.unwrap();
        forever.close_send();
        assert!(forever.message().await.unwrap().is_some());
        drop(forever);

        assert_eq!(
            *ended.borrow(),
            [Code::Ok, Code::InvalidArgument, Code::Cancelled]
        );
        channel.close();
        server.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn http3_needs_a_udp_endpoint() {
    rt::test(|| async {
        let endpoint = Endpoint::from_static("unix:/nonexistent/grpc.sock").http3(true);
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(
            err.message().contains("HTTP/3 runs over UDP only"),
            "{err:?}"
        );
    });
}

/// The test below on compio-sim: the server and the client each on a
/// machine of its own, and the client's machine loses power once its call
/// is answered, so it sends nothing more.
#[cfg(compio_sim)]
#[test]
fn shutdown_does_not_wait_for_a_vanished_client() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (stop, listening) = (Trigger::default(), Trigger::default());
        let server = common::on_host("server", {
            let (stop, listening) = (stop.clone(), listening.clone());
            let server_tls = pki.server();
            async move {
                let socket = compio::net::UdpSocket::bind("0.0.0.0:443").await.unwrap();
                listening.fire();
                let mut server = Server::builder().tls_config(server_tls).unwrap();
                server
                    .add_service(Svc::default())
                    .serve_http3_with_compio_socket(socket, stop.wait())
                    .await
            }
        });
        listening.wait().await;
        let endpoint = Endpoint::from_shared(format!("https://{}:443", server.ip()))
            .unwrap()
            .http3(true)
            .tls_config(pki.client().domain_name("localhost"))
            .unwrap();
        let answered = Trigger::default();
        let client = common::on_host("client", {
            let answered = answered.clone();
            async move {
                let c = Client::new(endpoint.connect_lazy());
                c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap();
                answered.fire();
                std::future::pending::<()>().await;
            }
        });
        answered.wait().await;
        compio_sim::machine::kill(client.machine());
        stop.fire();
        let shutdown = rt::timeout(Duration::from_secs(5), server.join()).await;
        assert!(
            shutdown.is_ok(),
            "the shutdown waited for the vanished client"
        );
    });
}

/// A graceful shutdown finishes once the calls in flight have ended, even
/// when a client went away without closing its connection: the server
/// doesn't wait out QUIC's idle timeout for it.
#[cfg(not(compio_sim))]
#[test]
fn shutdown_does_not_wait_for_a_vanished_client() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = server.endpoint();
        // The client runs on a runtime of its own, which ends without
        // closing its QUIC connection.
        let client = std::thread::spawn(move || {
            rt::block_on(async move {
                let c = Client::new(endpoint.connect_lazy());
                c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap();
            });
        });
        // Wait without blocking this core: it serves the call.
        while !client.is_finished() {
            rt::sleep(Duration::from_millis(5)).await;
        }
        client.join().unwrap();
        let shutdown = rt::timeout(Duration::from_secs(5), server.shutdown()).await;
        assert!(
            shutdown.is_ok(),
            "the shutdown waited for the vanished client"
        );
    });
}

/// What a raw h3 server saw of a client's call and connection.
#[derive(Default)]
struct Wire {
    /// How the call's request stream ended.
    stream: Option<String>,
    /// How the connection ended.
    connection: Option<String>,
}

/// An h3 server that answers one call's headers and then records how its
/// request stream and the connection end.
async fn h3_observer(pki: &certs::Pki) -> (SocketAddr, Rc<RefCell<Wire>>) {
    let quic = compio::quic::ServerBuilder::new_with_rustls_server_config(pki.rustls_server())
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let addr = quic.local_addr().unwrap();
    let wire = Rc::new(RefCell::new(Wire::default()));
    let seen = wire.clone();
    rt::spawn(async move {
        let incoming = quic.wait_incoming().await.unwrap();
        let connection = incoming.await.unwrap();
        let mut h3 = compio::quic::h3::server::Connection::<_, Bytes>::new(connection)
            .await
            .unwrap();
        let ended = loop {
            match h3.accept().await {
                Ok(Some(resolver)) => {
                    let (_, mut stream) = resolver.resolve_request().await.unwrap();
                    let head = http::Response::builder()
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    stream.send_response(head).await.unwrap();
                    let seen = seen.clone();
                    rt::spawn(async move {
                        let ended = loop {
                            match stream.recv_data().await {
                                Ok(Some(_)) => continue,
                                Ok(None) => break "end".to_owned(),
                                Err(compio::quic::h3::error::StreamError::RemoteTerminate {
                                    code,
                                }) => break format!("reset {code:?}"),
                                Err(e) => break format!("error {e}"),
                            }
                        };
                        seen.borrow_mut().stream = Some(ended);
                    })
                    .detach();
                }
                // The client's GOAWAY, once its calls have ended.
                Ok(None) => break "goaway".to_owned(),
                Err(e) => break format!("error {e}"),
            }
        };
        seen.borrow_mut().connection = Some(ended);
        drop(quic);
    })
    .detach();
    (addr, wire)
}

/// On the wire, as over HTTP/2: closing resets each open stream with
/// H3_REQUEST_CANCELLED, then sends GOAWAY, so the server sees every call
/// end.
#[test]
fn close_resets_each_stream_then_sends_goaway() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (addr, wire) = h3_observer(&pki).await;
        let channel = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap()
            .connect_lazy();
        let stream: ClientStream = channel
            .call("/test.Svc/Hold", Request::new(()), 1024)
            .await
            .unwrap();
        stream.headers().await.unwrap();
        let reading = rt::spawn(async move { stream.message().await });
        rt::sleep(Duration::from_millis(50)).await;
        channel.close();
        let read = rt::timeout(Duration::from_secs(3), reading)
            .await
            .expect("the read ends promptly")
            .unwrap();
        assert_eq!(read.unwrap_err().code(), Code::Cancelled);
        for _ in 0..300 {
            if wire.borrow().connection.is_some() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let wire = wire.borrow();
        assert_eq!(wire.stream.as_deref(), Some("reset H3_REQUEST_CANCELLED"));
        assert_eq!(wire.connection.as_deref(), Some("goaway"));
    });
}

/// Oxia's case over HTTP/3: shutting the channel down while a stream is
/// open cancels the server's handler, and its graceful stop finishes
/// promptly.
#[test]
fn shutdown_lets_the_server_stop_gracefully() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        c.inner().shutdown();
        let err = loop {
            match s.message().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("the stream ended without an error"),
                Err(err) => break err,
            }
        };
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        assert!(eventually(&dropped).await, "the server handler is dropped");
        let stopped = rt::timeout(Duration::from_secs(3), server.shutdown()).await;
        assert!(stopped.is_ok(), "the server's graceful stop waited");
        drop(s);
    });
}

/// QUIC uses the same rustls configs, so the key logs cover HTTP/3 too.
#[test]
fn key_logs_cover_http3() {
    rt::test(|| async {
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        let server_log = dir.join(format!("grpc-compio-h3-{pid}-server-keys.log"));
        let client_log = dir.join(format!("grpc-compio-h3-{pid}-client-keys.log"));
        let _ = crate::common::real_fs::remove_file(&server_log);
        let _ = crate::common::real_fs::remove_file(&client_log);
        let pki = certs::Pki::new();
        let server = start_tls(
            Svc::default(),
            Server::builder(),
            pki.server().key_log_path(&server_log),
            pki.client().key_log_path(&client_log),
        )
        .await;
        let c = server.client();
        let resp = c
            .unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 3);
        let secrets = |path: &std::path::Path| {
            let mut lines: Vec<String> = crate::common::real_fs::read_to_string(path)
                .unwrap()
                .lines()
                .filter(|l| l.contains("TRAFFIC_SECRET_0 "))
                .map(str::to_owned)
                .collect();
            lines.sort();
            lines
        };
        let client = secrets(&client_log);
        assert_eq!(client.len(), 2, "{client:?}");
        assert_eq!(secrets(&server_log), client);
        c.inner().close();
        server.shutdown().await;
        let _ = crate::common::real_fs::remove_file(&server_log);
        let _ = crate::common::real_fs::remove_file(&client_log);
    });
}

/// A call to `/test.Svc/Big` with `pad` bytes of request metadata, asking
/// for `header` and `trailer` bytes back.
async fn big(c: &Client<Channel>, pad: usize, header: usize, trailer: usize) -> Result<(), Status> {
    let mut req = Request::new(num(1));
    if pad > 0 {
        req.metadata_mut()
            .insert("x-pad", "v".repeat(pad).parse().unwrap());
    }
    req.metadata_mut()
        .insert("x-header-len", header.to_string().parse().unwrap());
    req.metadata_mut()
        .insert("x-trailer-len", trailer.to_string().parse().unwrap());
    c.unary(req, "/test.Svc/Big", Codec::default())
        .await
        .map(drop)
}

#[test]
fn request_metadata_over_the_servers_limit_fails() {
    rt::test(|| async {
        let builder = Server::builder().http2_max_header_list_size(4096);
        let server = start(Svc::default(), builder).await;
        let c = server.client();
        // Once the server's SETTINGS are in, h3 refuses to send more.
        big(&c, 100, 0, 0).await.unwrap();
        let status = big(&c, 5000, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        big(&c, 100, 0, 0).await.unwrap();
        server.shutdown().await;
    });
}

#[test]
fn the_server_refuses_some_calls_between_the_limits() {
    rt::test(|| async {
        let builder = Server::builder()
            .http2_soft_max_header_list_size(1000)
            .http2_max_header_list_size(3000);
        let server = start(Svc::default(), builder).await;
        let c = server.client();
        let mut codes = Vec::new();
        for _ in 0..64 {
            codes.push(big(&c, 1800, 0, 0).await.map_err(|s| s.code()));
        }
        let ok = codes.iter().filter(|c| c.is_ok()).count();
        let refused = codes
            .iter()
            .filter(|c| **c == Err(Code::ResourceExhausted))
            .count();
        assert_eq!(ok + refused, codes.len(), "{codes:?}");
        assert!(ok > 0 && refused > 0, "{ok} passed, {refused} refused");
        server.shutdown().await;
    });
}

#[test]
fn response_metadata_over_the_channels_limit_fails_the_call() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = Client::new(
            server
                .endpoint()
                .http2_max_header_list_size(2048)
                .connect_lazy(),
        );
        big(&c, 0, 0, 0).await.unwrap();
        for (header, trailer) in [(3000, 0), (0, 3000)] {
            let status = big(&c, 0, header, trailer).await.unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        }
        big(&c, 0, 1000, 1000).await.unwrap();
        server.shutdown().await;
    });
}

/// How long a server takes to finish once told to stop.
async fn time_to_stop(server: Running) -> Duration {
    let started = std::time::Instant::now();
    server.shutdown().await;
    started.elapsed()
}

/// The test below on compio-sim: the server and the client each on a
/// machine of its own, and the client's machine loses power once its call
/// is answered, so it never reads the GOAWAY nor closes the connection.
#[cfg(compio_sim)]
#[test]
fn draining_gives_a_silent_client_a_moment_then_closes() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (stop, listening) = (Trigger::default(), Trigger::default());
        let server = common::on_host("server", {
            let (stop, listening) = (stop.clone(), listening.clone());
            let server_tls = pki.server();
            async move {
                let socket = compio::net::UdpSocket::bind("0.0.0.0:443").await.unwrap();
                listening.fire();
                let mut server = Server::builder().tls_config(server_tls).unwrap();
                server
                    .add_service(Svc::default())
                    .serve_http3_with_compio_socket(socket, stop.wait())
                    .await
            }
        });
        listening.wait().await;
        let endpoint = Endpoint::from_shared(format!("https://{}:443", server.ip()))
            .unwrap()
            .http3(true)
            .tls_config(pki.client().domain_name("localhost"))
            .unwrap();
        let answered = Trigger::default();
        let client = common::on_host("client", {
            let answered = answered.clone();
            async move {
                let c = Client::new(endpoint.connect_lazy());
                let resp = c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
                assert_eq!(resp.await.unwrap().into_inner().value, 1);
                answered.fire();
                std::future::pending::<()>().await;
            }
        });
        answered.wait().await;
        compio_sim::machine::kill(client.machine());
        let started = rt::now();
        stop.fire();
        server.join().await.unwrap();
        let took = rt::now() - started;
        // The connection's last call is done, but the server leaves the
        // client a moment to close it before closing it: not QUIC's 30 s
        // idle timeout.
        assert!(
            took >= Duration::from_millis(900),
            "closed at once: {took:?}"
        );
        assert!(took < Duration::from_secs(3), "{took:?}");
    });
}

#[cfg(not(compio_sim))]
#[test]
fn draining_gives_a_silent_client_a_moment_then_closes() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = server.endpoint();
        let (called, wait_called) = std::sync::mpsc::channel();
        // A client that makes a call, then goes silent: its thread blocks,
        // so it never reads the GOAWAY nor closes the connection.
        let client = std::thread::spawn(move || {
            rt::block_on(async move {
                let c = Client::new(endpoint.connect_lazy());
                let resp = c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
                assert_eq!(resp.await.unwrap().into_inner().value, 1);
                called.send(()).unwrap();
                std::thread::sleep(Duration::from_secs(3));
            });
        });
        while wait_called.try_recv().is_err() {
            rt::sleep(Duration::from_millis(5)).await;
        }
        let took = time_to_stop(server).await;
        // The connection's last call is done, but the server leaves the
        // client a moment to close it (it may still be taking the response)
        // before closing it: not QUIC's 30 s idle timeout.
        assert!(
            took >= Duration::from_millis(900),
            "closed at once: {took:?}"
        );
        assert!(took < Duration::from_secs(3), "{took:?}");
        client.join().unwrap();
    });
}

#[test]
fn draining_ends_once_the_client_closes() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
        assert_eq!(resp.await.unwrap().into_inner().value, 1);
        // The client closes on the GOAWAY, its calls done: the server
        // doesn't wait out the moment it would give a silent one.
        let took = time_to_stop(server).await;
        assert!(took < Duration::from_millis(800), "{took:?}");
        c.inner().close();
    });
}

/// A call open when the server stops gracefully finishes on the draining
/// connection, though the channel's next call tries (and may fail) to
/// connect again meanwhile (#146).
#[test]
fn a_reconnect_leaves_a_draining_connections_calls_running() {
    rt::test(|| async {
        let svc = Svc::default();
        let (started, gate) = (svc.started.clone(), svc.gate.clone());
        let server = start(svc, Server::builder()).await;
        let channel = server
            .endpoint()
            .connect_timeout(Duration::from_millis(300))
            .connect_lazy();
        let a = rt::spawn({
            let c = Client::new(channel.clone());
            async move {
                c.unary(Request::new(num(7)), "/test.Svc/Gate", Codec::default())
                    .await
            }
        });
        assert!(eventually(&started).await);
        server.stop.fire();
        rt::sleep(Duration::from_millis(50)).await;
        // Whether the new connection comes up or not, A's stays.
        let b = Client::new(channel);
        let next = b.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
        let _ = rt::timeout(Duration::from_secs(10), next)
            .await
            .expect("B still waiting");
        gate.fire();
        let answer = rt::timeout(Duration::from_secs(10), a)
            .await
            .expect("A still waiting")
            .unwrap()
            .unwrap();
        assert_eq!(answer.into_inner().value, 7);
        server.serving.await.unwrap().unwrap();
    });
}
