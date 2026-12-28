//! `Channel::observer` and `Endpoint::observer`: a `CallObserver` on a
//! client sees each call start, each of its events in order (messages as
//! plain bytes and as sizes on the wire, the half-close, the response
//! headers and trailers, what its attempts came to), then its end, with the
//! status the caller gets: also for a call that never reached a server, or
//! that was dropped.

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use futures_util::future::{Either, select};
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client, RetryStats};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{
    CallInfo, CallObserver, CallSpan, CallType, ClientInterceptor, ClientNext,
};
use grpc_compio::{Code, GrpcMethod, Request, Response, Status, rt};
use prost::Message;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

fn bytes(value: i64) -> Vec<u8> {
    num(value).encode_to_vec()
}

type Codec = ProstCodec<Num, Num>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req| async move {
                    let mut response = Response::new(req.into_inner());
                    response
                        .metadata_mut()
                        .insert("x-head", MetadataValue::from_static("h"));
                    Ok(response)
                })
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::not_found("nothing"))
                })
                .await
            }
            "/test.Svc/Double" => {
                use futures_util::StreamExt;
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Event {
    Start {
        path: String,
        tag: Option<String>,
        call_type: Option<CallType>,
        has_deadline: bool,
    },
    Request(Vec<u8>),
    SentBytes(usize),
    RequestEnd,
    Headers(Option<String>),
    Response(Vec<u8>),
    ReceivedBytes(usize),
    Trailers(Option<String>),
    Stats(RetryStats),
    Cancel,
    End(Code),
}

/// Logs what it sees, each event tagged with its name.
#[derive(Clone)]
struct Log {
    name: &'static str,
    events: Rc<RefCell<Vec<(&'static str, Event)>>>,
}

impl Log {
    fn new() -> Self {
        Log::named("log", Rc::default())
    }

    fn named(name: &'static str, events: Rc<RefCell<Vec<(&'static str, Event)>>>) -> Self {
        Log { name, events }
    }

    fn push(&self, event: Event) {
        self.events.borrow_mut().push((self.name, event));
    }

    fn take(&self) -> Vec<Event> {
        let events = std::mem::take(&mut *self.events.borrow_mut());
        events.into_iter().map(|(_, e)| e).collect()
    }
}

impl CallObserver for Log {
    type Span = Log;

    fn on_start(&self, call: &CallInfo<'_>) -> Log {
        assert_eq!(call.remote_addr(), None);
        assert!(call.is_client());
        self.push(Event::Start {
            path: call.path().to_owned(),
            tag: call
                .metadata()
                .get("x-tag")
                .map(|v| v.to_str().unwrap().to_owned()),
            call_type: call.call_type(),
            has_deadline: call.deadline().is_some(),
        });
        self.clone()
    }
}

impl CallSpan for Log {
    fn on_request_message(&self, message: &[u8]) {
        self.push(Event::Request(message.to_vec()));
    }

    fn on_message_sent_bytes(&self, size: usize) {
        self.push(Event::SentBytes(size));
    }

    fn on_request_end(&self) {
        self.push(Event::RequestEnd);
    }

    fn on_response_headers(&self, metadata: &MetadataMap) {
        let head = metadata
            .get("x-head")
            .map(|v| v.to_str().unwrap().to_owned());
        self.push(Event::Headers(head));
    }

    fn on_response_message(&self, message: &[u8]) {
        self.push(Event::Response(message.to_vec()));
    }

    fn on_message_received_bytes(&self, size: usize) {
        self.push(Event::ReceivedBytes(size));
    }

    fn on_response_trailers(&self, trailers: &MetadataMap) {
        let status = trailers
            .get("grpc-status")
            .map(|v| v.to_str().unwrap().to_owned());
        self.push(Event::Trailers(status));
    }

    fn on_retry_stats(&self, stats: RetryStats) {
        self.push(Event::Stats(stats));
    }

    fn on_cancel(&self) {
        self.push(Event::Cancel);
    }

    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.push(Event::End(status.code()));
    }
}

fn start_event(path: &str, tag: Option<&str>, call_type: Option<CallType>) -> Event {
    Event::Start {
        path: path.into(),
        tag: tag.map(Into::into),
        call_type,
        has_deadline: false,
    }
}

async fn setup() -> (Running, Endpoint) {
    let server = start(Svc, Server::builder()).await;
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
    (server, endpoint)
}

#[test]
fn unary_events_in_order() {
    rt::test(|| async {
        let (server, endpoint) = setup().await;
        let log = Log::new();
        let c = Client::new(endpoint.connect_lazy().observer(log.clone()));
        let mut request = Request::new(num(7));
        request
            .metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        c.unary(request, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let size = bytes(7).len();
        assert_eq!(
            log.take(),
            [
                start_event("/test.Svc/Echo", Some("abc"), None),
                Event::Request(bytes(7)),
                Event::SentBytes(size),
                Event::RequestEnd,
                Event::Headers(Some("h".into())),
                Event::Response(bytes(7)),
                Event::ReceivedBytes(size),
                Event::Trailers(Some("0".into())),
                Event::Stats(RetryStats::default()),
                Event::End(Code::Ok),
            ]
        );
        // Trailers-Only: no headers, the one header block is the trailers.
        c.unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(
            log.take(),
            [
                start_event("/test.Svc/Fail", None, None),
                Event::Request(bytes(1)),
                Event::SentBytes(bytes(1).len()),
                Event::RequestEnd,
                Event::Trailers(Some("5".into())),
                Event::Stats(RetryStats::default()),
                Event::End(Code::NotFound),
            ]
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn generated_call_has_its_call_type_and_deadline() {
    rt::test(|| async {
        let (server, endpoint) = setup().await;
        let log = Log::new();
        let c = Client::new(endpoint.connect_lazy().observer(log.clone()));
        // What a generated client does.
        let mut request = Request::new(num(1));
        request
            .extensions_mut()
            .insert(GrpcMethod::new("test.Svc", "Echo"));
        request.set_timeout(Duration::from_secs(60));
        c.unary(request, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let events = log.take();
        assert_eq!(
            events[0],
            Event::Start {
                path: "/test.Svc/Echo".into(),
                tag: None,
                call_type: Some(CallType::Unary),
                has_deadline: true,
            }
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn observers_add_up_in_order() {
    rt::test(|| async {
        let (server, endpoint) = setup().await;
        let events = Rc::default();
        let first = Log::named("first", Rc::clone(&events));
        let second = Log::named("second", Rc::clone(&events));
        let channel = endpoint.connect_lazy().observer(first).observer(second);
        let c = Client::new(channel);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let events = events.borrow().clone();
        let of = |name| -> Vec<(usize, Event)> {
            let seen = events.iter().enumerate().filter(|(_, (n, _))| *n == name);
            seen.map(|(i, (_, e))| (i, e.clone())).collect()
        };
        let (first, second) = (of("first"), of("second"));
        // Both see every event, the first observer first.
        assert_eq!(first.len(), second.len(), "{events:?}");
        for ((i, a), (j, b)) in first.iter().zip(&second) {
            assert_eq!(a, b);
            assert!(i < j, "{events:?}");
        }
        assert_eq!(first.last().unwrap().1, Event::End(Code::Ok));
        c.inner().close();
        server.shutdown().await;
    });
}

/// A `Send` observer, for an endpoint.
#[derive(Clone, Default)]
struct Ends(Arc<Mutex<Vec<(String, Code)>>>);

struct EndsSpan(Ends, String);

impl CallObserver for Ends {
    type Span = EndsSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> EndsSpan {
        EndsSpan(self.clone(), call.path().to_owned())
    }
}

impl CallSpan for EndsSpan {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.0.0.lock().unwrap().push((self.1, status.code()));
    }
}

#[test]
fn endpoint_observer_sees_every_channel() {
    rt::test(|| async {
        let (server, endpoint) = setup().await;
        let ends = Ends::default();
        let endpoint = endpoint.observer(ends.clone());
        let log = Log::new();
        // The endpoint's observer first, then the channel's.
        let c = Client::new(endpoint.connect_lazy().observer(log.clone()));
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let balanced = Client::new(Channel::balance_list([endpoint.clone()]));
        balanced
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(
            *ends.0.lock().unwrap(),
            [
                ("/test.Svc/Echo".to_owned(), Code::Ok),
                ("/test.Svc/Fail".to_owned(), Code::NotFound),
            ]
        );
        assert_eq!(log.take().last(), Some(&Event::End(Code::Ok)));
        c.inner().close();
        balanced.inner().close();
        server.shutdown().await;
    });
}

/// Refuses every call itself, without opening it.
struct Refuse;

impl ClientInterceptor for Refuse {
    async fn call(
        &self,
        _path: &str,
        _request: Request<()>,
        _next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        Err(Status::permission_denied("refused"))
    }
}

/// Never answers.
struct Hang;

impl ClientInterceptor for Hang {
    async fn call(
        &self,
        _path: &str,
        _request: Request<()>,
        _next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        std::future::pending().await
    }
}

#[test]
fn calls_that_never_open_are_observed() {
    rt::test(|| async {
        let (server, endpoint) = setup().await;
        // A malformed path fails before any connection.
        let log = Log::new();
        let c = Client::new(endpoint.connect_lazy().observer(log.clone()));
        let err = c
            .unary(Request::new(num(1)), "no-slash", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(
            log.take(),
            [
                start_event("no-slash", None, None),
                Event::End(Code::Unimplemented)
            ]
        );
        // An interceptor refuses it: the observer sees it before the
        // interceptors.
        let c = Client::new(
            endpoint
                .connect_lazy()
                .interceptor(Refuse)
                .observer(log.clone()),
        );
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(
            log.take(),
            [
                start_event("/test.Svc/Echo", None, None),
                Event::End(Code::PermissionDenied)
            ]
        );
        // Dropped while opening.
        let c = Client::new(
            endpoint
                .connect_lazy()
                .interceptor(Hang)
                .observer(log.clone()),
        );
        let call = c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
        let timer = rt::sleep(Duration::from_millis(10));
        match select(Box::pin(call), Box::pin(timer)).await {
            Either::Left(_) => panic!("the interceptor never answers"),
            Either::Right(_) => {}
        }
        assert_eq!(
            log.take(),
            [
                start_event("/test.Svc/Echo", None, None),
                Event::Cancel,
                Event::End(Code::Cancelled)
            ]
        );
        server.shutdown().await;
    });
}

#[test]
fn dropped_call_is_cancelled() {
    rt::test(|| async {
        let (server, endpoint) = setup().await;
        let log = Log::new();
        let c = Client::new(endpoint.connect_lazy().observer(log.clone()));
        let input = futures_util::stream::pending::<Num>();
        let response = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        drop(response);
        // The task sending the requests holds the call until it stops.
        for _ in 0..100 {
            if log
                .events
                .borrow()
                .iter()
                .any(|(_, e)| matches!(e, Event::End(_)))
            {
                break;
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        let events = log.take();
        assert_eq!(
            events[events.len() - 3..],
            [
                Event::Cancel,
                Event::Stats(RetryStats::default()),
                Event::End(Code::Cancelled)
            ],
            "{events:?}"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn slot_aware_channel_observes_each_call_once() {
    rt::test(|| async {
        use grpc_compio::client::SlotAwareChannel;
        let (server, endpoint) = setup().await;
        let ends = Ends::default();
        let channel = SlotAwareChannel::new(endpoint.observer(ends.clone()));
        let c = Client::new(channel);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        c.unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(
            *ends.0.lock().unwrap(),
            [
                ("/test.Svc/Echo".to_owned(), Code::Ok),
                ("/test.Svc/Fail".to_owned(), Code::NotFound),
            ]
        );
        server.shutdown().await;
    });
}

#[test]
fn streaming_events_in_order() {
    rt::test(|| async {
        use futures_util::StreamExt;
        let (server, endpoint) = setup().await;
        let log = Log::new();
        let c = Client::new(endpoint.connect_lazy().observer(log.clone()));
        let input = futures_util::stream::iter((1..=3).map(num));
        let response = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let out: Vec<_> = response
            .into_inner()
            .map(|n| n.unwrap().value)
            .collect()
            .await;
        assert_eq!(out, [2, 4, 6]);
        let events = log.take();
        let of = |keep: fn(&Event) -> bool| -> Vec<Event> {
            events.iter().filter(|e| keep(e)).cloned().collect()
        };
        assert_eq!(
            of(|e| matches!(e, Event::Request(_))),
            [1, 2, 3].map(|i| Event::Request(bytes(i)))
        );
        assert_eq!(
            of(|e| matches!(e, Event::Response(_))),
            [2, 4, 6].map(|i| Event::Response(bytes(i)))
        );
        let position = |keep: fn(&Event) -> bool| events.iter().position(keep).unwrap();
        let last_sent = events
            .iter()
            .rposition(|e| matches!(e, Event::Request(_)))
            .unwrap();
        assert!(
            last_sent < position(|e| *e == Event::RequestEnd),
            "{events:?}"
        );
        assert!(
            position(|e| matches!(e, Event::Headers(_)))
                < position(|e| matches!(e, Event::Response(_))),
            "{events:?}"
        );
        assert_eq!(
            events[events.len() - 3..],
            [
                Event::Trailers(Some("0".into())),
                Event::Stats(RetryStats::default()),
                Event::End(Code::Ok)
            ]
        );
        c.inner().close();
        server.shutdown().await;
    });
}

/// What observers saw when calls started: the authority and the telemetry
/// label (gRFC A108).
#[derive(Clone, Default)]
struct Labels(Arc<Mutex<Vec<Started>>>);

/// The authority and the telemetry label a call started with.
type Started = (Option<String>, Option<String>);

impl CallObserver for Labels {
    type Span = EndsSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> EndsSpan {
        self.0.lock().unwrap().push((
            call.authority().map(str::to_owned),
            call.telemetry_label().map(str::to_owned),
        ));
        EndsSpan(Ends::default(), call.path().to_owned())
    }
}

/// A call's authority override and telemetry label reach the channel's
/// observers.
#[test]
fn observers_see_the_authority_and_telemetry_label() {
    use grpc_compio::client::TelemetryLabel;

    rt::test(|| async {
        let (server, endpoint) = setup().await;
        let labels = Labels::default();
        let c = Client::new(endpoint.connect_lazy().observer(labels.clone()));
        let mut request = Request::new(num(3));
        request.set_authority(http::uri::Authority::from_static("example.test"));
        request
            .extensions_mut()
            .insert(TelemetryLabel::new("checkout"));
        c.unary(request, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            *labels.0.lock().unwrap(),
            [(Some("example.test".to_owned()), Some("checkout".to_owned()))]
        );
        c.inner().close();
        server.shutdown().await;
    });
}
