//! `tracing` spans and events: one span per call on each side, with its fields
//! and final code, connection spans with their events, and handler events
//! nested under the call's span, also across a slot hand-off.
//!
//! A subscriber of the test's own captures everything. It is the global default
//! (slot threads need it too), so the tests take turns.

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
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, Slot, SlotId};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallType, TracePropagator};
use grpc_compio::{Code, Request, Response, Status};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Subscriber;
use tracing::{Event, Metadata};

#[path = "tracing/attempts.rs"]
mod attempts;
#[path = "tracing/calls.rs"]
mod calls;
#[path = "tracing/handoff.rs"]
mod handoff;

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

    fn current_span(&self) -> tracing_slot_current::Current {
        let state = self.state();
        match state.current() {
            Some(id) => tracing_slot_current::Current::new(Id::from_u64(id), state.spans[&id].meta),
            None => tracing_slot_current::Current::none(),
        }
    }
}

/// `tracing::span::Current`, by a shorter name.
mod tracing_slot_current {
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
    /// Forgets everything captured so far.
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
