//! `tracing` spans and events: one span per call on each side, with its
//! fields and final code, connection spans with their events, and handler
//! events nested under the call's span, also across a core hand-off. Runs
//! on compio, on compio-sim and on compio-sim.
//!
//! A subscriber of the test's own captures everything. It is the global
//! default (core threads need it too), so the tests take turns.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread::ThreadId;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Core, CoreId, Lookup, Placement, Route, RouteKey};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallType, TracePropagator};
use grpc_compio::{Code, Request, Response, Status};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Subscriber;
use tracing::{Event, Metadata};

// The capturing subscriber.

#[derive(Debug, Clone)]
struct SpanRec {
    name: &'static str,
    parent: Option<u64>,
    fields: BTreeMap<String, String>,
    meta: &'static Metadata<'static>,
    refs: usize,
    closed: bool,
}

#[derive(Debug, Clone)]
struct EventRec {
    message: String,
    fields: BTreeMap<String, String>,
    span: Option<u64>,
}

#[derive(Default)]
struct State {
    next: u64,
    spans: HashMap<u64, SpanRec>,
    events: Vec<EventRec>,
    /// The spans each thread is in, innermost last.
    stacks: HashMap<ThreadId, Vec<u64>>,
}

#[derive(Default, Clone)]
struct Capture(Arc<Mutex<State>>);

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl Capture {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl State {
    fn current(&self) -> Option<u64> {
        self.stacks
            .get(&std::thread::current().id())
            .and_then(|stack| stack.last().copied())
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let mut state = self.state();
        state.next += 1;
        let id = state.next;
        let parent = if attrs.is_root() {
            None
        } else if let Some(parent) = attrs.parent() {
            Some(parent.into_u64())
        } else {
            state.current()
        };
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        state.spans.insert(
            id,
            SpanRec {
                name: attrs.metadata().name(),
                parent,
                fields,
                meta: attrs.metadata(),
                refs: 1,
                closed: false,
            },
        );
        Id::from_u64(id)
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        let mut state = self.state();
        if let Some(rec) = state.spans.get_mut(&span.into_u64()) {
            values.record(&mut Fields(&mut rec.fields));
        }
    }

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut state = self.state();
        let span = if event.is_root() {
            None
        } else if let Some(parent) = event.parent() {
            Some(parent.into_u64())
        } else {
            state.current()
        };
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        let message = fields.remove("message").unwrap_or_default();
        state.events.push(EventRec {
            message,
            fields,
            span,
        });
    }

    fn enter(&self, span: &Id) {
        let mut state = self.state();
        let thread = std::thread::current().id();
        state
            .stacks
            .entry(thread)
            .or_default()
            .push(span.into_u64());
    }

    fn exit(&self, span: &Id) {
        let mut state = self.state();
        let thread = std::thread::current().id();
        if let Some(stack) = state.stacks.get_mut(&thread)
            && let Some(at) = stack.iter().rposition(|&s| s == span.into_u64())
        {
            stack.remove(at);
        }
    }

    fn clone_span(&self, span: &Id) -> Id {
        if let Some(rec) = self.state().spans.get_mut(&span.into_u64()) {
            rec.refs += 1;
        }
        span.clone()
    }

    fn try_close(&self, span: Id) -> bool {
        let mut state = self.state();
        let Some(rec) = state.spans.get_mut(&span.into_u64()) else {
            return false;
        };
        rec.refs -= 1;
        rec.closed = rec.refs == 0;
        rec.closed
    }

    fn current_span(&self) -> tracing_core_current::Current {
        let state = self.state();
        match state.current() {
            Some(id) => tracing_core_current::Current::new(Id::from_u64(id), state.spans[&id].meta),
            None => tracing_core_current::Current::none(),
        }
    }
}

/// `tracing::span::Current`, by a shorter name.
mod tracing_core_current {
    pub use tracing_core::span::Current;
}

/// The capture, installed once; the guard keeps other tests out.
fn capture() -> (Capture, MutexGuard<'static, ()>) {
    static CAPTURE: OnceLock<Capture> = OnceLock::new();
    static TURN: Mutex<()> = Mutex::new(());
    let turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let capture = CAPTURE
        .get_or_init(|| {
            let capture = Capture::default();
            tracing::subscriber::set_global_default(capture.clone()).unwrap();
            capture
        })
        .clone();
    (capture, turn)
}

impl Capture {
    /// Forgets everything captured so far (each simulated run starts
    /// afresh).
    fn clear(&self) {
        let mut state = self.state();
        state.spans.clear();
        state.events.clear();
    }

    fn spans(&self, name: &str) -> Vec<(u64, SpanRec)> {
        let state = self.state();
        let mut spans: Vec<_> = state
            .spans
            .iter()
            .filter(|(_, s)| s.name == name)
            .map(|(id, s)| (*id, s.clone()))
            .collect();
        spans.sort_by_key(|(id, _)| *id);
        spans
    }

    fn span(&self, id: u64) -> SpanRec {
        self.state().spans[&id].clone()
    }

    /// The one span `name` of `method` (`Service/Method`), once it has
    /// recorded its code.
    async fn call(&self, name: &str, method: &str) -> (u64, SpanRec) {
        let (service, method) = method.split_once('/').unwrap();
        for _ in 0..500 {
            let found: Vec<_> = self
                .spans(name)
                .into_iter()
                .filter(|(_, s)| {
                    s.fields.get("rpc.service").map(String::as_str) == Some(service)
                        && s.fields.get("rpc.method").map(String::as_str) == Some(method)
                })
                .collect();
            if found.len() == 1 && found[0].1.fields.contains_key("grpc.code") {
                return found.into_iter().next().unwrap();
            }
            assert!(found.len() <= 1, "one {name} span of {method}: {found:?}");
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "no ended {name} span of {service}/{method}: {:?}",
            self.spans(name)
        );
    }

    fn events(&self, message: &str) -> Vec<EventRec> {
        self.state()
            .events
            .iter()
            .filter(|e| e.message == message)
            .cloned()
            .collect()
    }

    /// Waits for an event `message` in a span named `span`.
    async fn event_in(&self, message: &str, span: &str) -> EventRec {
        for _ in 0..500 {
            let found = self.events(message).into_iter().find(|e| {
                e.span
                    .is_some_and(|id| self.state().spans.get(&id).is_some_and(|s| s.name == span))
            });
            if let Some(event) = found {
                return event;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "no event {message:?} in a {span} span: {:?}",
            self.state().events
        );
    }
}

// The service.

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
    const NAME: &'static str = "test.Traced";
}

impl Service for Svc {
    fn call_type(&self, method: &str) -> Option<CallType> {
        match method {
            "/test.Traced/Sum" => Some(CallType::ClientStreaming),
            "/test.Traced/Count" | "/test.Traced/Forever" => Some(CallType::ServerStreaming),
            "/test.Traced/Double" => Some(CallType::BidiStreaming),
            _ => Some(CallType::Unary),
        }
    }

    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        let retried = call.headers().contains_key("grpc-previous-rpc-attempts");
        match call.path() {
            // Fails UNAVAILABLE on the first attempt.
            "/test.Traced/Flaky" => {
                grpc.unary(call, |req| async move {
                    match retried {
                        true => Ok(Response::new(req.into_inner())),
                        false => Err(Status::unavailable("try again")),
                    }
                })
                .await
            }
            // The first attempt hangs; a hedged one answers.
            "/test.Traced/Hedged" => {
                grpc.unary(call, |req| async move {
                    if !retried {
                        rt::sleep(Duration::from_secs(3600)).await;
                    }
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Traced/Echo" => {
                grpc.unary(call, |req| async move {
                    tracing::info!(value = req.get_ref().value, "echo handler");
                    rt::sleep(Duration::from_millis(1)).await;
                    tracing::info!("echo handler again");
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Traced/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::invalid_argument("bad value"))
                })
                .await
            }
            "/test.Traced/Sum" => {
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
            "/test.Traced/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let items: Vec<Result<Num, Status>> = (0..n).map(|i| Ok(num(i))).collect();
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Traced/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            "/test.Traced/Sleep" => {
                grpc.unary(call, |_req| async move {
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Traced/Forever" => {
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

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

fn field<'a>(span: &'a SpanRec, name: &str) -> &'a str {
    span.fields
        .get(name)
        .unwrap_or_else(|| panic!("no field {name} in {span:?}"))
}

/// Checks the spans of both sides of a finished call.
async fn both_sides(
    cap: &Capture,
    method: &str,
    call_type: &str,
    code: Code,
    server_addr: SocketAddr,
) -> (u64, u64) {
    let (server_id, server) = cap.call("grpc.server", method).await;
    assert_eq!(field(&server, "rpc.call_type"), call_type, "{method}");
    assert_eq!(field(&server, "grpc.code"), format!("{code:?}"), "{method}");
    assert!(field(&server, "duration_us").parse::<u64>().is_ok());
    let peer: SocketAddr = field(&server, "peer").parse().unwrap();
    assert_eq!(peer.ip(), server_addr.ip());
    let (client_id, client) = cap.call("grpc.client", method).await;
    assert_eq!(field(&client, "rpc.call_type"), call_type, "{method}");
    assert_eq!(field(&client, "grpc.code"), format!("{code:?}"), "{method}");
    assert!(field(&client, "duration_us").parse::<u64>().is_ok());
    assert_eq!(field(&client, "peer"), server_addr.to_string());
    assert_eq!(field(&client, "target"), format!("http://{server_addr}/"));

    // A72's names, kinds and statuses.
    let dotted = method.replace('/', ".");
    assert_eq!(field(&server, "otel.name"), format!("Recv.{dotted}"));
    assert_eq!(field(&client, "otel.name"), format!("Sent.{dotted}"));
    assert_eq!(field(&server, "otel.kind"), "server");
    assert_eq!(field(&client, "otel.kind"), "client");
    for span in [&server, &client] {
        assert_eq!(field(span, "rpc.system"), "grpc");
        check_status(span, code);
    }

    // One attempt, under the call.
    let attempts = cap.attempts(client_id);
    assert_eq!(attempts.len(), 1, "{method}: {attempts:?}");
    let attempt = &attempts[0].1;
    assert_eq!(field(attempt, "otel.name"), format!("Attempt.{dotted}"));
    assert_eq!(field(attempt, "previous-rpc-attempts"), "0");
    assert_eq!(field(attempt, "transparent-retry"), "false");
    assert_eq!(field(attempt, "peer"), server_addr.to_string());
    assert_eq!(field(attempt, "grpc.code"), format!("{code:?}"));
    check_status(attempt, code);
    (server_id, client_id)
}

/// A72's span status: an error with a message unless `code` is OK.
fn check_status(span: &SpanRec, code: Code) {
    if code == Code::Ok {
        assert!(!span.fields.contains_key("otel.status_code"), "{span:?}");
        assert!(
            !span.fields.contains_key("otel.status_description"),
            "{span:?}"
        );
    } else {
        assert_eq!(field(span, "otel.status_code"), "error", "{span:?}");
        assert!(
            span.fields.contains_key("otel.status_description"),
            "{span:?}"
        );
    }
}

impl Capture {
    /// The attempt spans of the client call `call`, in order.
    fn attempts(&self, call: u64) -> Vec<(u64, SpanRec)> {
        self.spans("grpc.client.attempt")
            .into_iter()
            .filter(|(_, s)| s.parent == Some(call))
            .collect()
    }

    /// The A72 message events `message` in span `span`, as (`sequence-id`,
    /// `message-size`).
    fn messages(&self, message: &str, span: u64) -> Vec<(String, String)> {
        self.events(message)
            .into_iter()
            .filter(|e| e.span == Some(span))
            .map(|e| {
                (
                    e.fields["sequence-id"].clone(),
                    e.fields["message-size"].clone(),
                )
            })
            .collect()
    }
}

#[test]
fn unary_spans_and_connection_events() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            c.unary(Request::new(num(7)), "/test.Traced/Echo", Codec::default())
                .await
                .unwrap();
            let (server_id, _) =
                both_sides(&cap, "test.Traced/Echo", "unary", Code::Ok, server.addr).await;

            // The handler's events, before and after an await, are in the
            // call's span.
            for message in ["echo handler", "echo handler again"] {
                let events = cap.events(message);
                assert_eq!(events.len(), 1, "{message}");
                assert_eq!(events[0].span, Some(server_id), "{message}");
            }
            assert_eq!(cap.events("echo handler")[0].fields["value"], "7");

            // The call's span is in its connection's.
            let server_span = cap.span(server_id);
            let conn = cap.span(server_span.parent.expect("a parent"));
            assert_eq!(conn.name, "grpc.server.connection");
            assert_eq!(field(&conn, "local"), server.addr.to_string());
            for message in ["connection accepted", "HTTP/2 handshake done"] {
                cap.event_in(message, "grpc.server.connection").await;
            }
            for message in ["connecting", "connected", "HTTP/2 handshake done"] {
                cap.event_in(message, "grpc.client.connection").await;
            }
            let conns = cap.spans("grpc.client.connection");
            assert_eq!(
                field(&conns[0].1, "target"),
                format!("http://{}/", server.addr)
            );
            assert_eq!(field(&conns[0].1, "peer"), server.addr.to_string());

            // Closing: the client says why, and the server sees it go.
            c.inner().close();
            let closing = cap
                .event_in("closing connection", "grpc.client.connection")
                .await;
            assert!(closing.fields["reason"].contains("closed"), "{closing:?}");
            let closed = cap
                .event_in("connection closed", "grpc.server.connection")
                .await;
            assert!(closed.fields.contains_key("reason"), "{closed:?}");
            server.shutdown().await;
        }
    });
}

#[test]
fn streaming_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            let input = futures_util::stream::iter((1..=10).map(num));
            c.client_streaming(Request::new(input), "/test.Traced/Sum", Codec::default())
                .await
                .unwrap();
            let resp = c
                .server_streaming(Request::new(num(3)), "/test.Traced/Count", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().count().await, 3);
            let input = futures_util::stream::iter((1..=5).map(num));
            let resp = c
                .streaming(Request::new(input), "/test.Traced/Double", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().count().await, 5);
            for (method, kind) in [
                ("test.Traced/Sum", "client_streaming"),
                ("test.Traced/Count", "server_streaming"),
                ("test.Traced/Double", "bidi_streaming"),
            ] {
                let (_, client_id) = both_sides(&cap, method, kind, Code::Ok, server.addr).await;
                // Response streams are read outside the span; it closes
                // with the call.
                assert!(cap.span(client_id).closed, "{method}");
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn error_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            let err = c
                .unary(Request::new(num(1)), "/test.Traced/Fail", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::InvalidArgument);
            let (server_id, client_id) = both_sides(
                &cap,
                "test.Traced/Fail",
                "unary",
                Code::InvalidArgument,
                server.addr,
            )
            .await;
            let failed = cap.events("call failed");
            for id in [server_id, client_id] {
                let event = failed.iter().find(|e| e.span == Some(id)).unwrap();
                assert_eq!(event.fields["grpc.message"], "bad value");
            }

            // An unknown method still gets a span on both sides.
            let err = c
                .unary(Request::new(num(1)), "/test.Nope/Echo", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unimplemented);
            let (_, span) = cap.call("grpc.server", "test.Nope/Echo").await;
            assert_eq!(field(&span, "grpc.code"), "Unimplemented");
            assert_eq!(field(&span, "rpc.call_type"), "unknown");
            let (_, span) = cap.call("grpc.client", "test.Nope/Echo").await;
            assert_eq!(field(&span, "grpc.code"), "Unimplemented");

            // A call that never connects ends its span with the failure.
            let nowhere = Client::new(
                Endpoint::from_static("http://127.0.0.1:1")
                    .timeout(Duration::from_millis(200))
                    .connect_lazy(),
            );
            let err = nowhere
                .unary(Request::new(num(1)), "/test.Lost/Echo", Codec::default())
                .await
                .unwrap_err();
            let (_, span) = cap.call("grpc.client", "test.Lost/Echo").await;
            assert_eq!(field(&span, "grpc.code"), format!("{:?}", err.code()));
            assert!(span.closed);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn deadline_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder().timeout(Duration::from_millis(50))).await;
            let c = client(server.addr);
            let err = c
                .unary(Request::new(num(0)), "/test.Traced/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded);
            let (server_id, _) = both_sides(
                &cap,
                "test.Traced/Sleep",
                "unary",
                Code::DeadlineExceeded,
                server.addr,
            )
            .await;
            let took: u64 = field(&cap.span(server_id), "duration_us").parse().unwrap();
            assert!(took >= 50_000, "{took} µs");
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn client_deadline_span() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            // Connect first: the deadline is about the call, and a dial that
            // outlasts it on a slow machine would end the call before the
            // server saw it, so there would be no server span.
            c.inner().ready().await.unwrap();
            let mut req = Request::new(num(0));
            req.set_timeout(Duration::from_millis(50));
            let err = c
                .unary(req, "/test.Traced/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded);
            let (_, span) = cap.call("grpc.client", "test.Traced/Sleep").await;
            assert_eq!(field(&span, "grpc.code"), "DeadlineExceeded");
            // The server's timer and the client's reset race: either ends it.
            let (_, span) = cap.call("grpc.server", "test.Traced/Sleep").await;
            assert!(
                ["DeadlineExceeded", "Cancelled"].contains(&field(&span, "grpc.code")),
                "{span:?}"
            );
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn cancel_and_reset_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);

            // Cancelled by its handle, once the server has the call: a
            // cancel on a timer can come before a slow machine has sent the
            // request, and then the server has no span.
            let mut req = Request::new(num(0));
            let handle = req.cancellation_handle();
            let watching = cap.clone();
            let canceller = rt::spawn(async move {
                while watching.spans("grpc.server").is_empty() {
                    rt::sleep(Duration::from_millis(2)).await;
                }
                handle.cancel();
            });
            let err = c
                .unary(req, "/test.Traced/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Cancelled);
            canceller.await.unwrap();
            both_sides(
                &cap,
                "test.Traced/Sleep",
                "unary",
                Code::Cancelled,
                server.addr,
            )
            .await;

            // A response stream dropped midway: the client resets it.
            let resp = c
                .server_streaming(
                    Request::new(num(0)),
                    "/test.Traced/Forever",
                    Codec::default(),
                )
                .await
                .unwrap();
            let mut s = resp.into_inner();
            assert_eq!(s.message().await.unwrap().unwrap().value, 0);
            drop(s);
            let (_, client_id) = both_sides(
                &cap,
                "test.Traced/Forever",
                "server_streaming",
                Code::Cancelled,
                server.addr,
            )
            .await;
            assert!(cap.span(client_id).closed);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn goaway_on_shutdown() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            c.unary(Request::new(num(1)), "/test.Traced/Echo", Codec::default())
                .await
                .unwrap();
            // The connection is still open: shutting down sends GOAWAY.
            server.shutdown().await;
            let goaway = cap
                .event_in("sending GOAWAY", "grpc.server.connection")
                .await;
            assert!(goaway.fields.contains_key("reason"), "{goaway:?}");
            let received = cap
                .event_in("received GOAWAY", "grpc.client.connection")
                .await;
            assert_eq!(received.fields["reason"], "NO_ERROR");
            cap.event_in("connection closed", "grpc.client.connection")
                .await;
        }
    });
}

// Core routing: a call handed to another core.

struct Handed;

impl NamedService for Handed {
    const NAME: &'static str = "test.Handed";
}

impl Service for Handed {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |req| async move {
                tracing::info!("handed handler");
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

/// Every key belongs to core 1; with `miss`, each lookup misses and
/// resolving says so.
#[derive(Clone, Copy)]
struct AllOnOne {
    miss: bool,
}

impl Placement for AllOnOne {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        if self.miss {
            Lookup::Miss
        } else {
            Lookup::Core(CoreId::new(1))
        }
    }

    fn resolve(&self, _key: RouteKey) -> Pin<Box<dyn Future<Output = Option<CoreId>>>> {
        Box::pin(async {
            rt::sleep(Duration::from_millis(1)).await;
            Some(CoreId::new(1))
        })
    }
}

fn key(_method: &str, _metadata: &MetadataMap) -> Route {
    Route::Key(RouteKey::from(0))
}

/// Serves as `core` on a listener of its own, until `stop`.
async fn serve_core(
    core: Core,
    placement: AllOnOne,
    addr: Arc<Mutex<Option<SocketAddr>>>,
    stop: Arc<Mutex<bool>>,
) {
    // On compio-sim the server is a machine of its own, which the test
    // reaches at its address.
    #[cfg(not(compio_sim))]
    let any = "127.0.0.1:0".parse().unwrap();
    #[cfg(compio_sim)]
    let any = "0.0.0.0:0".parse().unwrap();
    let listener = Listener::bind(any, ListenerOptions::new()).await.unwrap();
    let local = listener.local_addr().unwrap();
    #[cfg(compio_sim)]
    let local = SocketAddr::new(compio_sim::machine::current().unwrap().ip(), local.port());
    *addr.lock().unwrap() = Some(local);
    let stopped = async move {
        while !*stop.lock().unwrap() {
            rt::sleep(Duration::from_millis(5)).await;
        }
    };
    Server::builder()
        .core(&core)
        .route_by(placement, key)
        .add_service(Handed)
        .serve_with_listener(listener, stopped)
        .await
        .unwrap();
}

#[test]
fn handed_call_nests_under_its_span() {
    handed_call_nests(AllOnOne { miss: false });
}

/// Also when the accepting core awaited the placement first.
#[test]
fn resolved_handed_call_nests_under_its_span() {
    handed_call_nests(AllOnOne { miss: true });
}

fn handed_call_nests(placement: AllOnOne) {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let stop = Arc::new(Mutex::new(false));
            let mut addrs = Vec::new();
            let mut runners = Vec::new();
            for core in Core::group(2) {
                let addr = Arc::new(Mutex::new(None));
                addrs.push(addr.clone());
                let make = {
                    let stop = stop.clone();
                    move || serve_core(core, placement, addr, stop)
                };
                #[cfg(not(compio_sim))]
                runners.push(std::thread::spawn(move || rt::block_on(make())));
                #[cfg(compio_sim)]
                runners.push(make);
            }
            // On compio-sim, one process whose core `i` serves core `i`.
            #[cfg(compio_sim)]
            let runners = {
                let finished = Arc::new(Mutex::new(false));
                let done = finished.clone();
                let process = compio_sim::process::Builder::new("server").cores(2);
                common::on_process(process, async move {
                    let serving: Vec<_> = runners
                        .into_iter()
                        .enumerate()
                        .map(|(core, make)| compio_sim::process::spawn_on_core(core, make()))
                        .collect();
                    for core in serving {
                        core.await.unwrap();
                    }
                    *done.lock().unwrap() = true;
                });
                [finished]
            };
            let mut ready = Vec::new();
            for addr in addrs {
                loop {
                    if let Some(addr) = *addr.lock().unwrap() {
                        ready.push(addr);
                        break;
                    }
                    rt::sleep(Duration::from_millis(1)).await;
                }
            }

            // Accepted on core 0, run on core 1.
            let c = client(ready[0]);
            c.unary(Request::new(num(3)), "/test.Handed/Echo", Codec::default())
                .await
                .unwrap();
            let (call_id, call) = cap.call("grpc.server", "test.Handed/Echo").await;
            assert_eq!(field(&call, "grpc.code"), "Ok");
            let handler = cap.events("handed handler");
            assert_eq!(handler.len(), 1);
            assert_eq!(handler[0].span, Some(call_id));
            // Its parent is the connection, on the accepting core.
            let conn = cap.span(call.parent.expect("a parent"));
            assert_eq!(conn.name, "grpc.server.connection");
            assert_eq!(field(&conn, "local"), ready[0].to_string());

            c.inner().close();
            *stop.lock().unwrap() = true;
            for runner in runners {
                #[cfg(not(compio_sim))]
                {
                    // Joined off this thread: its runtime must keep going.
                    while !runner.is_finished() {
                        rt::sleep(Duration::from_millis(1)).await;
                    }
                    runner.join().unwrap();
                }
                #[cfg(compio_sim)]
                while !*runner.lock().unwrap() {
                    rt::sleep(Duration::from_millis(1)).await;
                }
            }
        }
    });
}

/// A client call dropped while it is still opening (waiting for a
/// connection) ends its span CANCELLED.
#[test]
fn a_call_dropped_while_opening_ends_its_span() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let addr = server.addr;
            server.shutdown().await;
            let c = client(addr);
            let mut request = Request::new(num(1));
            request.set_wait_for_ready(true);
            let call = c.unary(request, "/test.Traced/Echo", Codec::default());
            assert!(rt::timeout(Duration::from_millis(200), call).await.is_err());
            let (_, span) = cap.call("grpc.client", "test.Traced/Echo").await;
            assert_eq!(field(&span, "grpc.code"), "Cancelled");
            c.inner().close();
        }
    });
}

/// A72's message events: on the client's attempt span and the server's
/// call span, numbered each way from 0, with each message's size.
#[test]
fn message_events() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            let input = futures_util::stream::iter((1..=10).map(num));
            c.client_streaming(Request::new(input), "/test.Traced/Sum", Codec::default())
                .await
                .unwrap();
            let (server_id, client_id) = both_sides(
                &cap,
                "test.Traced/Sum",
                "client_streaming",
                Code::Ok,
                server.addr,
            )
            .await;
            let attempt = cap.attempts(client_id)[0].0;
            // Each request (1..=10) and the reply (55) is two bytes.
            let ten: Vec<_> = (0..10).map(|i| (i.to_string(), "2".to_owned())).collect();
            let one = vec![("0".to_owned(), "2".to_owned())];
            assert_eq!(cap.messages("Outbound message", attempt), ten);
            assert_eq!(cap.messages("Inbound message", attempt), one);
            assert_eq!(cap.messages("Inbound message", server_id), ten);
            assert_eq!(cap.messages("Outbound message", server_id), one);
            // None go to the call's own span.
            assert!(cap.messages("Outbound message", client_id).is_empty());
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// A channel to `addr` whose service config gives `test.Traced` `policy`.
fn with_policy(addr: SocketAddr, policy: &str) -> Client<Channel> {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "test.Traced"}}], {policy}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .service_config(config);
    Client::new(Channel::from_endpoint(endpoint))
}

/// A retried call has a span for each attempt, and records the time it
/// waited between them.
#[test]
fn retry_attempt_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = with_policy(
                server.addr,
                r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.05s",
                    "maxBackoff": "0.2s", "backoffMultiplier": 2,
                    "retryableStatusCodes": ["UNAVAILABLE"]}"#,
            );
            c.unary(Request::new(num(3)), "/test.Traced/Flaky", Codec::default())
                .await
                .unwrap();
            let (client_id, call) = cap.call("grpc.client", "test.Traced/Flaky").await;
            assert_eq!(field(&call, "grpc.code"), "Ok");
            check_status(&call, Code::Ok);
            assert!(field(&call, "retry_delay_us").parse::<u64>().unwrap() > 0);
            let attempts = cap.attempts(client_id);
            assert_eq!(attempts.len(), 2, "{attempts:?}");
            let (first, second) = (&attempts[0].1, &attempts[1].1);
            assert_eq!(field(first, "previous-rpc-attempts"), "0");
            assert_eq!(field(first, "grpc.code"), "Unavailable");
            check_status(first, Code::Unavailable);
            assert_eq!(field(first, "otel.status_description"), "try again");
            assert_eq!(field(second, "previous-rpc-attempts"), "1");
            assert_eq!(field(second, "transparent-retry"), "false");
            assert_eq!(field(second, "grpc.code"), "Ok");
            assert_eq!(field(second, "peer"), server.addr.to_string());
            check_status(second, Code::Ok);
            for (_, attempt) in &attempts {
                assert!(attempt.closed, "{attempt:?}");
            }
            // The reply came on the second attempt.
            assert_eq!(cap.messages("Inbound message", attempts[1].0).len(), 1);
            assert!(cap.messages("Inbound message", attempts[0].0).is_empty());
            // Both sent the request.
            for (id, _) in &attempts {
                assert_eq!(cap.messages("Outbound message", *id).len(), 1);
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// A hedged call has a span for each attempt; the one that lost ends
/// CANCELLED.
#[test]
fn hedged_attempt_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = with_policy(
                server.addr,
                r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "0.05s",
                    "nonFatalStatusCodes": ["UNAVAILABLE"]}"#,
            );
            c.unary(
                Request::new(num(3)),
                "/test.Traced/Hedged",
                Codec::default(),
            )
            .await
            .unwrap();
            let (client_id, call) = cap.call("grpc.client", "test.Traced/Hedged").await;
            check_status(&call, Code::Ok);
            let attempts = cap.attempts(client_id);
            assert_eq!(attempts.len(), 2, "{attempts:?}");
            let (first, second) = (&attempts[0].1, &attempts[1].1);
            assert_eq!(field(first, "previous-rpc-attempts"), "0");
            assert_eq!(field(first, "grpc.code"), "Cancelled");
            assert_eq!(field(second, "previous-rpc-attempts"), "1");
            assert_eq!(field(second, "grpc.code"), "Ok");
            // Each attempt sent the request; the reply came on the second.
            for (id, _) in &attempts {
                assert_eq!(cap.messages("Outbound message", *id).len(), 1);
            }
            assert_eq!(cap.messages("Inbound message", attempts[1].0).len(), 1);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// What [`Recorder`] saw: each attempt's span and the header it wrote, and
/// each server call's span and the header it read.
#[derive(Default)]
struct Propagated {
    injected: Vec<(u64, String)>,
    extracted: Vec<(u64, Option<String>)>,
}

/// A propagator that writes `test-trace: attempt-N` (N counting its
/// injections; not the span ID, whose digits would change the header's
/// encoded size from run to run and so a simulated run's course), and
/// records each attempt span and what the server read into which span.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Propagated>>);

fn span_id(span: &tracing::Span) -> u64 {
    span.id().map_or(0, |id| id.into_u64())
}

impl TracePropagator for Recorder {
    fn inject(&self, attempt: &tracing::Span, metadata: &mut MetadataMap) {
        let mut seen = self.0.lock().unwrap();
        let value = format!("attempt-{}", seen.injected.len());
        metadata.insert("test-trace", value.parse().unwrap());
        seen.injected.push((span_id(attempt), value));
    }

    fn extract(&self, metadata: &MetadataMap, call: &tracing::Span) {
        let header = metadata
            .get("test-trace")
            .map(|v| v.to_str().unwrap().to_owned());
        self.0
            .lock()
            .unwrap()
            .extracted
            .push((span_id(call), header));
    }
}

/// A trace propagator writes each attempt's context, retries included,
/// from inside the attempt's span, and the server reads it into its call's
/// span before the handler runs.
#[test]
fn propagator_runs_per_attempt() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let recorder = Recorder::default();
            let server = start(Svc, Server::builder().trace_propagator(recorder.clone())).await;
            let config = r#"{"methodConfig": [{"name": [{"service": "test.Traced"}],
                "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                "maxBackoff": "0.1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#
                .parse::<ServiceConfig>()
                .unwrap();
            let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .service_config(config)
                .trace_propagator(recorder.clone());
            let c = Client::new(Channel::from_endpoint(endpoint));
            c.unary(Request::new(num(1)), "/test.Traced/Flaky", Codec::default())
                .await
                .unwrap();
            let (client_id, _) = cap.call("grpc.client", "test.Traced/Flaky").await;
            let attempts: Vec<u64> = cap.attempts(client_id).iter().map(|(id, _)| *id).collect();
            assert_eq!(attempts.len(), 2);
            let servers: Vec<u64> = cap.spans("grpc.server").iter().map(|(id, _)| *id).collect();
            let seen = std::mem::take(&mut *recorder.0.lock().unwrap());
            // One injection per attempt, each in its own span.
            let injected: Vec<u64> = seen.injected.iter().map(|(id, _)| *id).collect();
            assert_eq!(injected, attempts);
            // Each server call read its attempt's header, into its own span.
            let extracted: Vec<_> = seen.extracted.iter().map(|(id, _)| *id).collect();
            assert_eq!(extracted, servers);
            let headers: Vec<_> = seen.extracted.iter().map(|(_, h)| h.clone()).collect();
            let sent: Vec<_> = seen.injected.iter().map(|(_, h)| Some(h.clone())).collect();
            assert_eq!(headers, sent);
            c.inner().close();
            server.shutdown().await;
        }
    });
}
