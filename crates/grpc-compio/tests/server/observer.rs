//! The server's call observer: what it sees at the start and end of each
//! call, message counts, and exactly one end for every call, including
//! deadlines and resets. Runs on compio and on compio-sim.

use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, CallType, InterceptedService};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

type Codec = ProstCodec<Num, Num>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    fn call_type(&self, method: &str) -> Option<CallType> {
        match method {
            "/test.Svc/Sum" => Some(CallType::ClientStreaming),
            "/test.Svc/Count" | "/test.Svc/Forever" => Some(CallType::ServerStreaming),
            "/test.Svc/Double" => Some(CallType::BidiStreaming),
            "/test.Svc/Nope" => None,
            _ => Some(CallType::Unary),
        }
    }

    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::invalid_argument("bad value"))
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
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let items: Vec<Result<Num, Status>> = (0..n).map(|i| Ok(num(i))).collect();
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
            "/test.Svc/Sleep" => {
                grpc.unary(call, |_req| async move {
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Svc/Forever" => {
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold(0, |i| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(num(i)), i + 1))
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// What the observer saw of one call.
#[derive(Debug, Clone)]
struct Seen {
    method: String,
    tag: Option<String>,
    peer: Option<SocketAddr>,
    kind: Option<CallType>,
    received: usize,
    sent: usize,
    /// The code it ended with, and how many times it ended.
    ends: Vec<Code>,
    elapsed: Duration,
}

#[derive(Clone, Default)]
struct Recorder(Rc<RefCell<Vec<Seen>>>);

struct Span {
    log: Recorder,
    index: usize,
    received: Cell<usize>,
    sent: Cell<usize>,
}

impl CallObserver for Recorder {
    type Span = Span;

    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        assert!(!call.is_client());
        let mut log = self.0.borrow_mut();
        log.push(Seen {
            method: call.path().to_owned(),
            tag: call
                .metadata()
                .get("x-tag")
                .map(|v| v.to_str().unwrap().to_owned()),
            peer: call.remote_addr(),
            kind: call.call_type(),
            received: 0,
            sent: 0,
            ends: Vec::new(),
            elapsed: Duration::ZERO,
        });
        Span {
            log: self.clone(),
            index: log.len() - 1,
            received: Cell::new(0),
            sent: Cell::new(0),
        }
    }
}

impl CallSpan for Span {
    fn on_message_received(&self) {
        self.received.set(self.received.get() + 1);
    }

    fn on_message_sent(&self) {
        self.sent.set(self.sent.get() + 1);
    }

    fn on_end(self, status: &Status, elapsed: Duration) {
        let mut log = self.log.0.borrow_mut();
        let seen = &mut log[self.index];
        seen.received = self.received.get();
        seen.sent = self.sent.get();
        seen.ends.push(status.code());
        seen.elapsed = elapsed;
    }
}

impl Recorder {
    /// The calls seen, once every call that started has ended.
    async fn settled(&self) -> Vec<Seen> {
        for _ in 0..500 {
            if self.0.borrow().iter().all(|s| !s.ends.is_empty()) {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let log = self.0.borrow().clone();
        for seen in &log {
            assert_eq!(seen.ends.len(), 1, "{seen:?} ends exactly once");
        }
        log
    }

    /// The one call seen to `method`.
    async fn one(&self, method: &str) -> Seen {
        let log = self.settled().await;
        let mut calls: Vec<_> = log.into_iter().filter(|s| s.method == method).collect();
        assert_eq!(calls.len(), 1, "one call to {method}");
        calls.pop().unwrap()
    }
}

async fn observed(service: impl NamedService + Service, server: Server) -> (Running, Recorder) {
    let recorder = Recorder::default();
    let running = start(service, server.observer(recorder.clone())).await;
    (running, recorder)
}

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

#[test]
fn unary_start_and_end() {
    rt::test(|| async {
        let (server, rec) = observed(Svc, Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        c.unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let seen = rec.one("/test.Svc/Echo").await;
        assert_eq!(seen.ends, [Code::Ok]);
        assert_eq!(seen.tag.as_deref(), Some("abc"));
        assert_eq!(seen.kind, Some(CallType::Unary));
        assert_eq!(seen.peer.unwrap().ip(), server.addr.ip());
        assert_eq!((seen.received, seen.sent), (1, 1));
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        let seen = rec.one("/test.Svc/Fail").await;
        assert_eq!(seen.ends, [Code::InvalidArgument]);
        assert_eq!((seen.received, seen.sent), (1, 0));
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn streaming_message_counts() {
    rt::test(|| async {
        let (server, rec) = observed(Svc, Server::builder()).await;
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
        for (method, kind, received, sent) in [
            ("/test.Svc/Sum", CallType::ClientStreaming, 10, 1),
            ("/test.Svc/Count", CallType::ServerStreaming, 1, 3),
            ("/test.Svc/Double", CallType::BidiStreaming, 5, 5),
        ] {
            let seen = rec.one(method).await;
            assert_eq!(seen.ends, [Code::Ok], "{method}");
            assert_eq!(seen.kind, Some(kind), "{method}");
            assert_eq!((seen.received, seen.sent), (received, sent), "{method}");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn unknown_service_and_method() {
    rt::test(|| async {
        let (server, rec) = observed(Svc, Server::builder()).await;
        let c = client(server.addr);
        for path in ["/test.Other/Echo", "/test.Svc/Nope"] {
            let err = c
                .unary(Request::new(num(1)), path, Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unimplemented);
            let seen = rec.one(path).await;
            assert_eq!(seen.ends, [Code::Unimplemented]);
            assert_eq!(seen.kind, None, "{path}");
            assert_eq!(seen.sent, 0);
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_ends_with_deadline_exceeded() {
    rt::test(|| async {
        let (server, rec) =
            observed(Svc, Server::builder().timeout(Duration::from_millis(50))).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let seen = rec.one("/test.Svc/Sleep").await;
        assert_eq!(seen.ends, [Code::DeadlineExceeded]);
        assert!(seen.elapsed >= Duration::from_millis(50));
        c.inner().close();
        server.shutdown().await;
    });
}

/// The observed duration counts from when the request head arrived, as the
/// deadline does: a slow route key (run between the two) can't make a call
/// that ran to its deadline look shorter than its timeout. On compio the
/// key blocks the core for 20 ms; under the simulators it costs
/// no virtual time, so the check holds there trivially.
#[test]
fn deadline_duration_counts_from_the_request_head() {
    use crate::common::placements::HashPlacement;
    use grpc_compio::metadata::MetadataMap;
    use grpc_compio::routing::{Core, Route, RouteKey};
    rt::test(|| async {
        let core = Core::group(1).next().unwrap();
        let server = Server::builder()
            .timeout(Duration::from_millis(50))
            .core(&core)
            .route_by(
                HashPlacement::new(1),
                |_path: &str, _metadata: &MetadataMap| {
                    // A wall-clock delay; simulated time does not see it.
                    #[cfg(not(compio_sim))]
                    std::thread::sleep(Duration::from_millis(20));
                    Route::Key(RouteKey::from(0))
                },
            );
        let (server, rec) = observed(Svc, server).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let seen = rec.one("/test.Svc/Sleep").await;
        assert!(
            seen.elapsed >= Duration::from_millis(50),
            "{:?}",
            seen.elapsed
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_deadline_ends_once() {
    rt::test(|| async {
        let (server, rec) = observed(Svc, Server::builder()).await;
        let c = client(server.addr);
        // Connect first: the deadline is about the call, and a dial that
        // outlasts it under load would end the call before the server saw
        // it.
        c.inner().ready().await.unwrap();
        let mut req = Request::new(num(0));
        req.set_timeout(Duration::from_millis(50));
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        // The server's timer and the client's reset race: either ends it.
        let seen = rec.one("/test.Svc/Sleep").await;
        assert!(
            matches!(seen.ends[0], Code::DeadlineExceeded | Code::Cancelled),
            "{seen:?}"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_reset_ends_with_cancelled() {
    rt::test(|| async {
        let (server, rec) = observed(Svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        drop(s);
        let seen = rec.one("/test.Svc/Forever").await;
        assert_eq!(seen.ends, [Code::Cancelled]);
        assert_eq!(seen.received, 1);
        assert!(seen.sent >= 2, "{seen:?}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn interceptor_rejection_is_observed() {
    rt::test(|| async {
        let deny = |_req: Request<()>| Err(Status::unauthenticated("no"));
        let (server, rec) = observed(InterceptedService::new(Svc, deny), Server::builder()).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        let seen = rec.one("/test.Svc/Echo").await;
        assert_eq!(seen.ends, [Code::Unauthenticated]);
        assert_eq!(
            seen.kind,
            Some(CallType::Unary),
            "InterceptedService passes it on"
        );
        assert_eq!((seen.received, seen.sent), (0, 0));
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn many_concurrent_calls_each_end_once() {
    rt::test(|| async {
        let (server, rec) = observed(Svc, Server::builder()).await;
        let c = client(server.addr);
        let mut calls = Vec::new();
        for i in 0..50 {
            let c = c.clone();
            let path = if i % 2 == 0 {
                "/test.Svc/Echo"
            } else {
                "/test.Svc/Fail"
            };
            calls.push(rt::spawn(async move {
                c.unary(Request::new(num(i)), path, Codec::default())
                    .await
                    .map(drop)
                    .map_err(|s| s.code())
            }));
        }
        for call in calls {
            call.await.unwrap().ok();
        }
        let log = rec.settled().await;
        assert_eq!(log.len(), 50);
        let ok = log.iter().filter(|s| s.ends == [Code::Ok]).count();
        let bad = log
            .iter()
            .filter(|s| s.ends == [Code::InvalidArgument])
            .count();
        assert_eq!((ok, bad), (25, 25));
        c.inner().close();
        server.shutdown().await;
    });
}

/// The sizes a call took, then sent.
type CallSizes = (Vec<usize>, Vec<usize>);

/// Records the size on the wire of each message each call takes and sends.
#[derive(Clone, Default)]
struct Sizes(Rc<RefCell<Vec<CallSizes>>>);

struct SizeSpan {
    log: Sizes,
    received: RefCell<Vec<usize>>,
    sent: RefCell<Vec<usize>>,
}

impl CallObserver for Sizes {
    type Span = SizeSpan;

    fn on_start(&self, _call: &CallInfo<'_>) -> SizeSpan {
        SizeSpan {
            log: self.clone(),
            received: RefCell::default(),
            sent: RefCell::default(),
        }
    }
}

impl CallSpan for SizeSpan {
    fn on_message_received_bytes(&self, size: usize) {
        self.received.borrow_mut().push(size);
    }

    fn on_message_sent_bytes(&self, size: usize) {
        self.sent.borrow_mut().push(size);
    }

    fn on_end(self, _status: &Status, _elapsed: Duration) {
        let entry = (self.received.take(), self.sent.take());
        self.log.0.borrow_mut().push(entry);
    }
}

impl Sizes {
    async fn one(&self) -> CallSizes {
        for _ in 0..500 {
            if !self.0.borrow().is_empty() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let log = self.0.borrow();
        assert_eq!(log.len(), 1);
        log[0].clone()
    }
}

#[test]
fn message_sizes_are_their_bytes_on_the_wire() {
    rt::test(|| async {
        let sizes = Sizes::default();
        let server = start(Svc, Server::builder().observer(sizes.clone())).await;
        let c = client(server.addr);
        // `value: 300` encodes as a tag byte and a two-byte varint.
        let reply = c
            .unary(Request::new(num(300)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 300);
        assert_eq!(sizes.one().await, (vec![3], vec![3]));
        c.inner().close();
        server.shutdown().await;
    });
}

/// With compression, the sizes are the compressed bytes.
#[cfg(feature = "gzip")]
#[test]
fn message_sizes_are_compressed_sizes() {
    use grpc_compio::codec::CompressionEncoding;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Text {
        #[prost(string, tag = "1")]
        text: String,
    }

    struct Zip;

    impl NamedService for Zip {
        const NAME: &'static str = "test.Zip";
    }

    impl Service for Zip {
        async fn call(&self, call: Call) -> Status {
            Grpc::new(ProstCodec::<Text, Text>::default())
                .accept_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Gzip)
                .unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
        }
    }

    rt::test(|| async {
        let sizes = Sizes::default();
        let server = start(Zip, Server::builder().observer(sizes.clone())).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let c = Client::new(endpoint.connect_lazy())
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip);
        let text = "a".repeat(4000);
        let reply = c
            .unary(
                Request::new(Text { text: text.clone() }),
                "/test.Zip/Echo",
                ProstCodec::<Text, Text>::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().text, text);
        let (received, sent) = sizes.one().await;
        // 4003 bytes before compression; far fewer after.
        assert_eq!(received.len(), 1);
        assert_eq!(sent.len(), 1);
        assert!(received[0] > 0 && received[0] < 200, "{received:?}");
        assert!(sent[0] > 0 && sent[0] < 200, "{sent:?}");
        c.inner().close();
        server.shutdown().await;
    });
}

/// Records, for each call it sees start, the core it runs on and whether it
/// was handed off. Shared by every core of a routed server.
#[derive(Clone)]
struct HandOffs {
    core: u32,
    log: std::sync::Arc<std::sync::Mutex<Vec<(u32, bool)>>>,
}

struct NoSpan;

impl CallSpan for NoSpan {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for HandOffs {
    type Span = NoSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> NoSpan {
        self.log
            .lock()
            .unwrap()
            .push((self.core, call.is_handed_off()));
        NoSpan
    }
}

/// `CallInfo::is_handed_off` is true on the owner core for a call another
/// core accepted, and false for a call served on the core it arrived on.
/// Each core serves on its own address (on compio, its own thread), so the
/// test picks the accepting core by the address it connects to.
#[test]
fn handed_off_calls_are_reported_on_their_owner_core() {
    use crate::common::placements::{HashPlacement, shard_router};
    use grpc_compio::routing::Core;
    use grpc_compio::server::{Listener, ListenerOptions};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    rt::test(|| async {
        let n = 2;
        let log = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut addrs = Vec::new();
        let mut runners = Vec::new();
        for core in Core::group(n) {
            let slot = Arc::new(Mutex::new(None));
            let (log, stop, slot2) = (log.clone(), stop.clone(), slot.clone());
            let serve = move || async move {
                let listener =
                    Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                        .await
                        .unwrap();
                *slot2.lock().unwrap() = Some(listener.local_addr().unwrap());
                let me = core.id().get();
                let stopped = async move {
                    while !stop.load(Ordering::Acquire) {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                };
                Server::builder()
                    .observer(HandOffs { core: me, log })
                    .core(&core)
                    .route_by(HashPlacement::new(core.count()), shard_router)
                    .add_service(Svc)
                    .serve_with_listener(listener, stopped)
                    .await
                    .unwrap();
            };
            #[cfg(not(compio_sim))]
            runners.push(std::thread::spawn(move || rt::block_on(serve())));
            #[cfg(compio_sim)]
            runners.push(rt::spawn(serve()));
            loop {
                if let Some(addr) = *slot.lock().unwrap() {
                    addrs.push(addr);
                    break;
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        }
        let placement = HashPlacement::new(n);
        let c = client(addrs[0]);
        for (owner, handed_off) in [(0, false), (1, true)] {
            log.lock().unwrap().clear();
            let mut req = Request::new(num(1));
            let key = placement.key_on(owner);
            req.metadata_mut()
                .insert("shard-id", key.to_string().parse().unwrap());
            c.unary(req, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            assert_eq!(*log.lock().unwrap(), [(owner, handed_off)], "owner {owner}");
        }
        c.inner().close();
        stop.store(true, Ordering::Release);
        for runner in runners {
            #[cfg(not(compio_sim))]
            {
                while !runner.is_finished() {
                    rt::sleep(Duration::from_millis(1)).await;
                }
                runner.join().unwrap();
            }
            #[cfg(compio_sim)]
            runner.await.unwrap();
        }
    });
}

#[test]
fn observers_add_up() {
    rt::test(|| async {
        let (first, second) = (Recorder::default(), Recorder::default());
        let builder = Server::builder()
            .observer(first.clone())
            .observer(second.clone());
        let server = start(Svc, builder).await;
        let c = client(server.addr);
        c.unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        // Both see the call, start to end: a second observer doesn't
        // replace the first.
        for rec in [&first, &second] {
            let seen = rec.one("/test.Svc/Echo").await;
            assert_eq!(seen.ends, [Code::Ok]);
            assert_eq!((seen.received, seen.sent), (1, 1));
        }
        c.inner().close();
        server.shutdown().await;
    });
}
