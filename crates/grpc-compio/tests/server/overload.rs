//! Overload protection: the most connections a core serves, the most calls
//! a connection runs (the rest wait, deadlines running), and load shedding
//! with `RESOURCE_EXHAUSTED`.

use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use crate::common::placements::HashPlacement;
use bytes::Bytes;
use common::script::{open, path, script};
use common::{call, connect, framed, read_answer, request};
use grpc_compio::channelz::Channelz;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Core, Route, RouteKey};
use grpc_compio::server::Call;
use grpc_compio::server::{LoadShed, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use grpc_compio::{Code, Request, Status, rt};

/// Echoes the request.
fn echo() -> common::script::Script {
    script(|mut call: Call| async move {
        match call.requests.message().await {
            Ok(Some(message)) => {
                let _ = call.responses.send_message(message).await;
                Status::ok("")
            }
            Ok(None) => Status::ok(""),
            Err(status) => status,
        }
    })
}

/// One echo call on a new connection: its answer's code, or `None` when
/// the server closed the connection before answering.
async fn call_on_new_connection(addr: SocketAddr) -> Option<Code> {
    let attempt = async {
        let io = rt::TcpStream::connect(addr).await.ok()?;
        let (send, conn) = h2::client::handshake(io).await.ok()?;
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let mut send = send.ready().await.ok()?;
        let (response, mut stream) = send.send_request(request(&path("Echo"), &[]), false).ok()?;
        stream.send_data(framed(b"hi"), true).ok()?;
        let response = response.await.ok()?;
        let mut body = response.into_body();
        while let Some(chunk) = body.data().await {
            chunk.ok()?;
        }
        let trailers = body.trailers().await.ok()??;
        Some(Status::from_header_map(&trailers)?.code())
    };
    rt::timeout(Duration::from_secs(5), attempt)
        .await
        .expect("the server answers or closes within 5 s")
}

#[test]
fn connections_past_the_limit_are_closed_until_one_ends() {
    rt::test(|| async {
        let server = common::start(echo(), Server::builder().max_connections(2)).await;
        let mut a = connect(server.addr).await;
        let mut b = connect(server.addr).await;
        let hi = || framed(b"hi");
        assert_eq!(
            call(&mut a, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );
        assert_eq!(
            call(&mut b, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );

        // The third is closed at accept, before HTTP/2 starts.
        assert_eq!(call_on_new_connection(server.addr).await, None);
        assert_eq!(call_on_new_connection(server.addr).await, None);
        // The two served go on.
        assert_eq!(
            call(&mut a, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );

        // Once one closes, a new connection is served again.
        drop(a);
        let until = rt::now() + Duration::from_secs(5);
        loop {
            match call_on_new_connection(server.addr).await {
                Some(code) => break assert_eq!(code, Code::Ok),
                None if rt::now() < until => rt::sleep(Duration::from_millis(10)).await,
                None => panic!("no connection served after one closed"),
            }
        }
        assert_eq!(
            call(&mut b, request(&path("Echo"), &[]), hi()).await.code(),
            Code::Ok
        );
        server.shutdown().await;
    });
}

#[test]
fn a_full_server_still_shuts_down() {
    rt::test(|| async {
        let server = common::start(echo(), Server::builder().max_connections(1)).await;
        let mut a = connect(server.addr).await;
        let answer = call(&mut a, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(call_on_new_connection(server.addr).await, None);
        // GOAWAY reaches the connection it serves; the server returns.
        rt::timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("shutdown with a full server");
    });
}

const MS: Duration = Duration::from_millis(1);

/// An echo service that counts the handlers that started.
fn counted_echo() -> (common::script::Script, Rc<Cell<usize>>) {
    let started = Rc::new(Cell::new(0));
    let count = started.clone();
    let service = script(move |mut call: Call| {
        count.set(count.get() + 1);
        async move {
            match call.requests.message().await {
                Ok(Some(message)) => {
                    let _ = call.responses.send_message(message).await;
                    Status::ok("")
                }
                Ok(None) => Status::ok(""),
                Err(status) => status,
            }
        }
    });
    (service, started)
}

/// An echo call that waits for its request: its handler runs until
/// `release` sends it.
async fn held(h2: &h2::client::SendRequest<Bytes>) -> Held {
    held_with(h2, &[]).await
}

async fn held_with(h2: &h2::client::SendRequest<Bytes>, extra: &[(&str, &str)]) -> Held {
    let (response, tx) = open(h2, request(&path("Echo"), extra)).await;
    Held { response, tx }
}

struct Held {
    response: h2::client::ResponseFuture,
    tx: h2::SendStream<Bytes>,
}

impl Held {
    /// Sends the request; its answer.
    async fn release(mut self, message: &'static [u8]) -> common::Answer {
        self.tx.send_data(framed(message), true).unwrap();
        read_answer(self.response).await
    }

    async fn answer(self) -> common::Answer {
        read_answer(self.response).await
    }
}

#[test]
fn calls_past_the_limit_wait_their_turn() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder().concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        rt::sleep(50 * MS).await;
        assert_eq!(started.get(), 1, "the second call waits");

        // Another connection has a limit of its own.
        let mut other = connect(server.addr).await;
        let answer = call(&mut other, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(started.get(), 2);

        let a = a.release(b"a").await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.messages(), [Bytes::from_static(b"a")]);
        let b = b.release(b"b").await;
        assert_eq!(b.code(), Code::Ok);
        assert_eq!(b.messages(), [Bytes::from_static(b"b")]);
        assert_eq!(started.get(), 3);
        server.shutdown().await;
    });
}

#[test]
fn a_waiting_call_ends_at_its_deadline_without_running() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder().concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let mut h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held_with(&h2, &[("grpc-timeout", "50m")]).await;
        let sent = rt::now();
        let b = b.answer().await;
        assert_eq!(b.code(), Code::DeadlineExceeded);
        assert!(rt::now() - sent >= 40 * MS, "{:?}", rt::now() - sent);
        assert_eq!(started.get(), 1, "its handler never ran");

        // The running call and the queue go on as before.
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        let c = call(&mut h2, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        assert_eq!(started.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_full_queue_sheds_calls_with_resource_exhausted() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = common::start(service, server).await;
        let mut h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        let c = held(&h2).await.answer().await;
        assert_eq!(c.code(), Code::ResourceExhausted);
        assert!(
            c.status().message().contains("this connection"),
            "{}",
            c.status().message()
        );
        // Shed at once: Trailers-Only, and no pushback unless asked for.
        assert!(c.trailers.is_none());
        assert!(c.grpc().get("grpc-retry-pushback-ms").is_none());
        assert_eq!(started.get(), 1);

        // Recovered once the calls ahead end.
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        let d = call(&mut h2, request(&path("Echo"), &[]), framed(b"d")).await;
        assert_eq!(d.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn no_queue_sheds_every_call_past_the_limit() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(0);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await.answer().await;
        assert_eq!(b.code(), Code::ResourceExhausted);
        assert_eq!(started.get(), 1);
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn a_core_past_its_running_calls_sheds_with_pushback_then_recovers() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let shed = LoadShed::new()
            .concurrency_limit(1)
            .retry_pushback(Duration::from_millis(100));
        let server = common::start(service, Server::builder().load_shed(shed)).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        let a = held(&one).await;
        rt::sleep(10 * MS).await;
        // The limit is the core's: another connection is shed too.
        let b = call(&mut two, request(&path("Echo"), &[]), framed(b"b")).await;
        assert_eq!(b.code(), Code::ResourceExhausted);
        assert!(b.status().message().contains("server core"));
        assert_eq!(b.grpc()["grpc-retry-pushback-ms"], "100");
        assert_eq!(started.get(), 1);

        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        let c = call(&mut two, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn a_core_past_its_waiting_calls_sheds() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .load_shed(LoadShed::new().queue_limit(1));
        let server = common::start(service, server).await;
        let one = connect(server.addr).await;
        let two = connect(server.addr).await;
        let a = held(&one).await;
        let b = held(&one).await;
        // B waits on the core before connection two sends anything.
        rt::sleep(10 * MS).await;
        let c = held(&two).await;
        // Connection two has room in its own queue, but the core has none.
        let d = held(&two).await.answer().await;
        assert_eq!(d.code(), Code::ResourceExhausted);
        assert!(d.status().message().contains("server core"));
        assert_eq!(started.get(), 2);

        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        assert_eq!(c.release(b"c").await.code(), Code::Ok);
        // B left the core's queue: there is room again.
        let e = held(&two).await;
        let f = held(&two).await;
        assert_eq!(e.release(b"e").await.code(), Code::Ok);
        assert_eq!(f.release(b"f").await.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn waiting_calls_still_run_during_a_graceful_shutdown() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder().concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        rt::sleep(10 * MS).await;
        server.stop.fire();
        rt::sleep(10 * MS).await;
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        assert_eq!(started.get(), 2);
        rt::timeout(Duration::from_secs(5), server.serving)
            .await
            .expect("the server returns once both calls ended")
            .unwrap()
            .unwrap();
    });
}

#[test]
fn keepalive_keeps_a_connection_with_waiting_calls() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        // PINGs every 30 ms; a second for each answer, so a client slowed
        // by a loaded machine still answers in time.
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .http2_keepalive_interval(Duration::from_millis(30))
            .http2_keepalive_timeout(Duration::from_secs(1));
        let server = common::start(service, server).await;
        // Through a relay that records the frames, to count the PINGs.
        let (addr, frames) = crate::wire::relay(server.addr).await;
        let h2 = connect(addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        // Keep-alive rounds pass while B waits (two PINGs, however slow
        // the machine); the client answers them.
        until("two keep-alive PINGs", || {
            crate::wire::pings(&frames.borrow().from_server, false) >= 2
        })
        .await;
        assert_eq!(started.get(), 1, "B still waits");
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn routed_calls_count_on_the_connection_they_arrived_on() {
    rt::test(|| async {
        // Every call is routed to core 1, so core 0 runs none itself.
        let cores: Vec<Core> = Core::group(2).collect();
        let key = RouteKey::from(HashPlacement::new(2).key_on(1));
        let route = |server: Server, me: usize| {
            server.core(&cores[me]).route_by(
                HashPlacement::new(2),
                move |_path: &str, _metadata: &MetadataMap| Route::Key(key),
            )
        };
        let (zero, started_zero) = counted_echo();
        let (one, started_one) = counted_echo();
        let limited = Server::builder().concurrency_limit_per_connection(1);
        let core0 = common::start(zero, route(limited, 0)).await;
        let core1 = common::start(one, route(Server::builder(), 1)).await;
        let h2 = connect(core0.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        rt::sleep(50 * MS).await;
        assert_eq!((started_zero.get(), started_one.get()), (0, 1));
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        assert_eq!((started_zero.get(), started_one.get()), (0, 2));
        core0.shutdown().await;
        core1.shutdown().await;
    });
}

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
}

/// A channel to `server` with `policy` for `e2e.Core`.
fn channel_with(server: &common::Running, policy: &str) -> Channel {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "e2e.Core"}}], {policy}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
        .unwrap()
        .service_config(config);
    Channel::from_endpoint(endpoint)
}

async fn echo_call(channel: &Channel) -> Result<Vec<u8>, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Blob { data: vec![7] }),
            &path("Echo"),
            ProstCodec::<Blob, Blob>::default(),
        )
        .await
        .map(|r| r.into_inner().data)
}

/// A server shedding past one running call, with a 100 ms pushback. That
/// call is running when this returns, and is held until the server has
/// shed a call: the test's first attempt always finds the server busy,
/// and a later one finds it free, however slow the machine (no timed
/// window).
async fn busy_until_a_call_is_shed() -> (common::Running, Rc<Cell<usize>>) {
    let (service, started) = counted_echo();
    let events = Events::default();
    let shed = LoadShed::new()
        .concurrency_limit(1)
        .retry_pushback(Duration::from_millis(100));
    let server = Server::builder().load_shed(shed).observer(events.clone());
    let server = common::start(service, server).await;
    let h2 = connect(server.addr).await;
    let held = held(&h2).await;
    until("the held call runs", || started.get() == 1).await;
    rt::spawn(async move {
        until("a call is shed", || {
            let events = events.0.borrow();
            events
                .iter()
                .any(|event| matches!(event, OverloadEvent::CallShed { .. }))
        })
        .await;
        assert_eq!(held.release(b"a").await.code(), Code::Ok);
        drop(h2);
    })
    .detach();
    (server, started)
}

/// Waits until `done` says so, for at most 10 s.
async fn until(what: &str, done: impl Fn() -> bool) {
    let give_up = rt::now() + Duration::from_secs(10);
    while !done() {
        assert!(rt::now() < give_up, "{what}: not within 10 s");
        rt::sleep(MS).await;
    }
}

#[test]
fn a_retry_policy_listing_resource_exhausted_waits_out_the_pushback() {
    rt::test(|| async {
        let (server, started) = busy_until_a_call_is_shed().await;
        let channel = channel_with(
            &server,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                "maxBackoff": "0.01s", "backoffMultiplier": 1,
                "retryableStatusCodes": ["RESOURCE_EXHAUSTED"]}"#,
        );
        let sent = rt::now();
        assert_eq!(echo_call(&channel).await.unwrap(), [7]);
        // The pushback, not the 10 ms backoff, timed the retry.
        assert!(rt::now() - sent >= 90 * MS, "{:?}", rt::now() - sent);
        // The held call, then the retry: the shed attempt never ran.
        assert_eq!(started.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_policy_without_resource_exhausted_fails_a_shed_call_at_once() {
    rt::test(|| async {
        let (server, started) = busy_until_a_call_is_shed().await;
        let channel = channel_with(
            &server,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                "maxBackoff": "0.01s", "backoffMultiplier": 1,
                "retryableStatusCodes": ["UNAVAILABLE"]}"#,
        );
        let shed = echo_call(&channel).await.unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        assert_eq!(started.get(), 1);
        server.shutdown().await;
    });
}

#[test]
fn hedging_sends_the_next_attempt_after_the_pushback() {
    rt::test(|| async {
        let (server, started) = busy_until_a_call_is_shed().await;
        let channel = channel_with(
            &server,
            r#""hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "5s",
                "nonFatalStatusCodes": ["RESOURCE_EXHAUSTED"]}"#,
        );
        let sent = rt::now();
        assert_eq!(echo_call(&channel).await.unwrap(), [7]);
        // Not the 5 s hedging delay: the pushback said when.
        let took = rt::now() - sent;
        assert!(took >= 90 * MS && took < Duration::from_secs(2), "{took:?}");
        assert_eq!(started.get(), 2);
        server.shutdown().await;
    });
}

/// Keeps what overload protection told the observer.
#[derive(Clone, Default)]
struct Events(Rc<std::cell::RefCell<Vec<OverloadEvent>>>);

struct Quiet;

impl CallSpan for Quiet {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Events {
    type Span = Quiet;
    fn on_start(&self, _call: &CallInfo<'_>) -> Quiet {
        Quiet
    }
    fn on_overload(&self, event: OverloadEvent) {
        self.0.borrow_mut().push(event);
    }
}

#[test]
fn observers_and_channelz_see_what_overload_protection_did() {
    rt::test(|| async {
        let (service, _started) = counted_echo();
        let events = Events::default();
        let channelz = Channelz::new();
        let server = Server::builder()
            .observer(events.clone())
            .channelz(&channelz)
            .max_connections(1)
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        let c = held(&h2).await.answer().await;
        assert_eq!(c.code(), Code::ResourceExhausted);
        assert_eq!(call_on_new_connection(server.addr).await, None);

        let seen = events.0.borrow().clone();
        let kinds: Vec<&str> = seen
            .iter()
            .map(|event| match event {
                OverloadEvent::CallQueued { peer } => {
                    assert!(peer.is_some());
                    "queued"
                }
                OverloadEvent::CallShed { peer } => {
                    assert!(peer.is_some());
                    "shed"
                }
                OverloadEvent::ConnectionRefused { peer } => {
                    assert!(peer.is_some());
                    "refused"
                }
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, ["queued", "shed", "refused"]);

        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        // Channelz counts the shed call as a failed one.
        let servers = channelz.servers(0, 10).await;
        let calls = &servers.items[0].calls;
        assert_eq!((calls.started, calls.succeeded, calls.failed), (3, 2, 1));
        server.shutdown().await;
    });
}

/// Echoes the request; `Slow` first sleeps 200 ms, leaving what arrived
/// buffered.
fn slow_echo() -> common::script::Script {
    script(|mut call: Call| async move {
        if call.path().ends_with("/Slow") {
            rt::sleep(200 * MS).await;
        }
        match call.requests.message().await {
            Ok(Some(message)) => {
                let _ = call.responses.send_message(message).await;
                Status::ok("")
            }
            Ok(None) => Status::ok(""),
            Err(status) => status,
        }
    })
}

/// A server on `max` bytes of memory budget whose observer keeps what
/// overload protection did.
async fn on_budget(max: usize) -> (common::Running, Events) {
    let events = Events::default();
    let shed = LoadShed::new()
        .max_buffered_bytes(max)
        .retry_pushback(Duration::from_millis(100));
    let server = Server::builder().observer(events.clone()).load_shed(shed);
    (common::start(slow_echo(), server).await, events)
}

/// Each overload event is a memory-budget one.
fn all_over_budget(events: &Events) -> usize {
    let seen = events.0.borrow();
    for event in seen.iter() {
        let OverloadEvent::CallOverMemoryBudget { peer } = event else {
            panic!("expected only memory-budget events, got {event:?}");
        };
        assert!(peer.is_some());
    }
    seen.len()
}

#[test]
fn a_core_holding_its_memory_budget_sheds_new_calls_until_handlers_take_it() {
    rt::test(|| async {
        let (server, events) = on_budget(100).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        // 5 + 95 bytes, the whole budget, held while its handler sleeps.
        let (a, mut tx) = open(&one, request(&path("Slow"), &[])).await;
        tx.send_data(framed(&[7; 95]), true).unwrap();
        rt::sleep(20 * MS).await;

        let b = call(&mut two, request(&path("Echo"), &[]), framed(b"b")).await;
        assert_eq!(b.code(), Code::ResourceExhausted);
        assert!(
            b.status().message().contains("memory budget"),
            "{}",
            b.status().message()
        );
        assert!(b.trailers.is_none(), "shed at once, Trailers-Only");
        assert_eq!(b.grpc()["grpc-retry-pushback-ms"], "100");

        // A's handler takes its message: the core has room again.
        let a = read_answer(a).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.messages(), [Bytes::from(vec![7; 95])]);
        let c = call(&mut two, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        assert_eq!(all_over_budget(&events), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_message_that_does_not_fit_fails_its_call_and_frees_its_bytes() {
    rt::test(|| async {
        let (server, events) = on_budget(1000).await;
        let h2 = connect(server.addr).await;
        // Announces 2000 bytes, of which 100 arrive: the call fails before
        // the rest does.
        let (big, mut tx) = open(&h2, request(&path("Echo"), &[])).await;
        tx.send_data(framed(&[1; 2000]).slice(..105), false)
            .unwrap();
        let big = read_answer(big).await;
        assert_eq!(big.code(), Code::ResourceExhausted);
        assert!(
            big.status().message().contains("memory budget"),
            "{}",
            big.status().message()
        );
        assert_eq!(big.grpc()["grpc-retry-pushback-ms"], "100");
        drop(tx);

        // None of its bytes still count: a message needing 995 of the 1000
        // bytes fits, arriving in two parts.
        let (fits, mut tx) = open(&h2, request(&path("Echo"), &[])).await;
        let message = framed(&[2; 990]);
        tx.send_data(message.slice(..505), false).unwrap();
        rt::sleep(10 * MS).await;
        tx.send_data(message.slice(505..), true).unwrap();
        let fits = read_answer(fits).await;
        assert_eq!(fits.code(), Code::Ok);
        assert_eq!(fits.messages(), [Bytes::from(vec![2; 990])]);
        assert_eq!(all_over_budget(&events), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_reset_call_frees_its_bytes() {
    rt::test(|| async {
        let (server, events) = on_budget(100).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        let (_a, mut tx) = open(&one, request(&path("Slow"), &[])).await;
        tx.send_data(framed(&[7; 95]), false).unwrap();
        rt::sleep(20 * MS).await;
        let b = call(&mut two, request(&path("Echo"), &[]), framed(b"b")).await;
        assert_eq!(b.code(), Code::ResourceExhausted);

        // The client gives up on A while its handler still sleeps.
        tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(20 * MS).await;
        let c = call(&mut two, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        assert_eq!(all_over_budget(&events), 1);
        server.shutdown().await;
    });
}

// Bug hunt (server): a call cancelled while it waits must leave the queue
// at once, giving back its connection's and its core's queue slot.

#[test]
fn a_call_cancelled_while_waiting_frees_its_connection_queue_slot() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let events = Events::default();
        let server = Server::builder()
            .observer(events.clone())
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let mut b = held(&h2).await;
        rt::sleep(10 * MS).await;
        // The client gives up on B while it waits.
        b.tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(10 * MS).await;
        // B's slot is free: C waits instead of being shed.
        let c = held(&h2).await;
        rt::sleep(10 * MS).await;
        let shed = events
            .0
            .borrow()
            .iter()
            .filter(|e| matches!(e, OverloadEvent::CallShed { .. }))
            .count();
        assert_eq!(
            shed, 0,
            "C was shed: cancelled B still holds the only queue slot"
        );
        let cancelled = events
            .0
            .borrow()
            .iter()
            .filter(|e| matches!(e, OverloadEvent::QueuedCallCancelled { .. }))
            .count();
        assert_eq!(cancelled, 1, "B's cancel is reported once");
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(c.release(b"c").await.code(), Code::Ok);
        server.shutdown().await;
        drop(started);
    });
}

#[test]
fn a_call_cancelled_while_waiting_frees_its_core_queue_slot() {
    rt::test(|| async {
        let (service, _started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .load_shed(LoadShed::new().queue_limit(1));
        let server = common::start(service, server).await;
        let one = connect(server.addr).await;
        let two = connect(server.addr).await;
        let a = held(&one).await;
        let mut b = held(&one).await;
        rt::sleep(10 * MS).await;
        b.tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(10 * MS).await;
        // Connection two: C runs, D waits in the core slot B gave back.
        let c = held(&two).await;
        let mut d = held(&two).await;
        let early = rt::timeout(20 * MS, &mut d.response).await;
        assert!(
            early.is_err(),
            "D was answered at once ({:?}): the core still counts cancelled B as waiting",
            early
                .ok()
                .map(|r| r.map(|r| r.headers().get("grpc-message").cloned()))
        );
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(c.release(b"c").await.code(), Code::Ok);
        assert_eq!(
            d.release(b"d").await.code(),
            Code::Ok,
            "D runs once C ended"
        );
        server.shutdown().await;
    });
}

#[test]
fn a_call_cancelled_while_waiting_never_runs_its_handler() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder().concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let mut b = held(&h2).await;
        rt::sleep(10 * MS).await;
        b.tx.send_reset(h2::Reason::CANCEL);
        rt::sleep(10 * MS).await;
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        rt::sleep(10 * MS).await;
        assert_eq!(started.get(), 1, "cancelled B's handler ran once A ended");
        server.shutdown().await;
    });
}
