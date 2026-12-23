//! Edge paths of public types, each through the public API: a `Status`
//! printed into a writer that fails, and parsed from bad headers while a
//! subscriber takes every level; ORCA load reports in trailers that don't
//! decode; draining a stream for its trailers; and a metadata value
//! iterator walked from the back. A process of its own, since it installs
//! a process-wide subscriber.

use std::any::Any;
use std::cell::RefCell;
use std::error::Error as _;
use std::fmt::{self, Write as _};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Once;
use std::time::{Duration, Instant};

use futures_util::stream;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output, PickArgs, PickResult,
    Picked, PolicyBuilder, Registry, Update,
};
use grpc_compio::client::lb::{LoadReport, Policy, SubchannelState};
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::server::{Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status, rt};
use http::{HeaderMap, HeaderValue};
use serde_json::{Map, Value};
use tracing_core::field::{Field, Visit};
use tracing_core::span::{Attributes, Id, Record};
use tracing_core::{Event, Interest, Metadata, Subscriber};

/// Takes every event at every level, and formats each field, as a real
/// subscriber would.
struct Everything;

struct Format;

impl Visit for Format {
    fn record_debug(&mut self, _field: &Field, value: &dyn fmt::Debug) {
        let _ = format!("{value:?}");
    }
}

impl Subscriber for Everything {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::always()
    }

    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        event.record(&mut Format);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

fn subscriber() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| tracing_core::dispatcher::set_global_default(Everything.into()).unwrap());
}

/// Fails the `n`th write (from 0).
struct FailingAt(usize);

impl fmt::Write for FailingAt {
    fn write_str(&mut self, _: &str) -> fmt::Result {
        if self.0 == 0 {
            return Err(fmt::Error);
        }
        self.0 -= 1;
        Ok(())
    }
}

#[test]
fn a_status_stops_printing_when_its_writer_fails() {
    let caused = Status::from_error(Box::new(std::io::Error::other("disk on fire")));
    let mut full = String::new();
    write!(full, "{caused}").unwrap();
    assert!(full.contains("caused by"), "{full}");
    // However many writes succeed first, a failure ends the printing with
    // an error, at the code, the message or the source.
    let writes = (0..64)
        .find(|&n| write!(FailingAt(n), "{caused}").is_ok())
        .unwrap();
    assert!(writes >= 3, "{writes}");
    for n in 0..writes {
        assert!(write!(FailingAt(n), "{caused}").is_err(), "{n}");
    }
    // Without a source there is none to give.
    assert!(Status::not_found("gone").source().is_none());
    assert!(caused.source().is_some());
}

#[test]
fn bad_status_headers_are_logged_when_a_subscriber_listens() {
    subscriber();
    assert_eq!(Code::from_bytes(b"x1"), Code::Unknown);

    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", HeaderValue::from_static("nope"));
    let status = Status::from_header_map(&headers).unwrap();
    assert_eq!(status.code(), Code::Internal);

    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", HeaderValue::from_static("5"));
    // Percent-decodes to bytes that are not UTF-8.
    headers.insert("grpc-message", HeaderValue::from_static("%FF%FE"));
    headers.insert(
        "grpc-status-details-bin",
        HeaderValue::from_static("not base64!"),
    );
    let status = Status::from_header_map(&headers).unwrap();
    assert_eq!(status.code(), Code::Unknown);
    assert!(status.details().is_empty());
}

#[test]
fn a_missing_or_invalid_keys_values_walk_from_the_back_to_nothing() {
    let mut map = MetadataMap::new();
    map.append("x-k", MetadataValue::from_static("a"));
    map.append("x-k", MetadataValue::from_static("b"));
    assert_eq!(map.get_all("x-k").iter().next_back().unwrap(), "b");
    assert!(map.get_all("x-missing").iter().next_back().is_none());
    // A name no key can have, or a binary one asked for as ASCII.
    assert!(map.get_all("not a key").iter().next_back().is_none());
    assert!(map.get_all("x-k-bin").iter().next_back().is_none());
}

// ---------------------------------------------------------------------------
// A server: `Report` answers with the request's bytes as its ORCA trailer;
// `Count` streams `n` messages and then fails if asked to.

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "vec", tag = "1")]
    report: Vec<u8>,
    #[prost(uint32, tag = "2")]
    n: u32,
    #[prost(bool, tag = "3")]
    fail: bool,
}

type Codec = ProstCodec<Msg, Msg>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "edge.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/edge.Svc/Report" => {
                grpc.unary(call, |request: Request<Msg>| async move {
                    let mut status = Status::aborted("a report");
                    status.metadata_mut().insert_bin(
                        "endpoint-load-metrics-bin",
                        MetadataValue::from_bytes(&request.into_inner().report),
                    );
                    Err::<Response<Msg>, _>(status)
                })
                .await
            }
            _ => {
                grpc.server_streaming(call, |request: Request<Msg>| async move {
                    let ask = request.into_inner();
                    let mut items: Vec<Result<Msg, Status>> = (0..ask.n)
                        .map(|n| {
                            Ok(Msg {
                                n,
                                ..Msg::default()
                            })
                        })
                        .collect();
                    if ask.fail {
                        items.push(Err(Status::data_loss("cut short")));
                    }
                    Ok(Response::new(stream::iter(items)))
                })
                .await
            }
        }
    }
}

async fn server() -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Server::builder().add_service(Svc);
    rt::spawn(router.listener(listener).serve()).detach();
    addr
}

#[test]
fn trailers_drain_the_messages_left_and_end_with_a_failed_streams_status() {
    rt::test(|| async {
        let addr = server().await;
        let client = Client::new(
            Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect_lazy(),
        );
        let count = |n, fail| {
            client.server_streaming(
                Request::new(Msg {
                    n,
                    fail,
                    ..Msg::default()
                }),
                "/edge.Svc/Count",
                Codec::default(),
            )
        };
        // Three messages nobody read, then the trailers.
        let mut messages: Streaming<Msg> = count(3, false).await.unwrap().into_inner();
        assert!(messages.trailers().await.unwrap().is_some());
        assert!(messages.message().await.unwrap().is_none());
        // A stream that fails after its messages: the trailers are its error.
        let mut failing = count(2, true).await.unwrap().into_inner();
        assert_eq!(failing.trailers().await.unwrap_err().code(), Code::DataLoss);
    });
}

// ---------------------------------------------------------------------------
// ORCA: a policy that picks its only endpoint and keeps the load reports it
// hears about.

thread_local! {
    static REPORTS: RefCell<Vec<LoadReport>> = const { RefCell::new(Vec::new()) };
}

struct Recording;

#[derive(Debug)]
struct RecordingConfig;

impl PolicyBuilder for Recording {
    fn name(&self) -> &'static str {
        "recording"
    }

    fn parse_config(
        &self,
        _: &Map<String, Value>,
        _: &str,
        _: &Registry,
        _: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(RecordingConfig))
    }
}

impl LbConfig for RecordingConfig {
    fn name(&self) -> &'static str {
        "recording"
    }

    fn build(&self, _: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RecordingPolicy(None))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct RecordingPolicy(Option<EndpointId>);

struct Only(EndpointId);

impl EndpointPicker for Only {
    fn pick(&self, _: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0))
    }
}

impl LoadBalancer for RecordingPolicy {
    fn update(&mut self, update: Update, _: Instant, out: &mut Output) -> Result<(), Status> {
        let first = update.endpoints?.first().map(|e| e.id);
        self.0 = first;
        if let Some(id) = first {
            out.connect(id);
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _: Instant,
        out: &mut Output,
    ) {
        match state {
            SubchannelState::Ready => out.publish(SubchannelState::Ready, Rc::new(Only(id))),
            SubchannelState::Idle => out.connect(id),
            other => out.publish_fixed(other.clone()),
        }
    }

    fn load_report(&mut self, _: EndpointId, report: &LoadReport, _: Instant, _: &mut Output) {
        REPORTS.with(|r| r.borrow_mut().push(report.clone()));
    }

    fn exit_idle(&mut self, _: Instant, out: &mut Output) {
        if let Some(id) = self.0 {
            out.connect(id);
        }
    }
}

/// A double field (wire type 1).
fn double(field: u8, value: f64) -> Vec<u8> {
    let mut out = vec![field << 3 | 1];
    out.extend_from_slice(&value.to_le_bytes());
    out
}

#[test]
fn orca_trailers_that_dont_decode_report_nothing() {
    rt::test(|| async {
        let addr = server().await;
        let mut registry = Registry::default();
        registry.register(Recording);
        let policy = Policy::from_json_with(&registry, r#"[{"recording": {}}]"#).unwrap();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://backends"),
            StaticResolver::new([addr]),
            policy,
        );
        let client = Client::new(channel);
        let malformed: [&[u8]; 8] = [
            // A varint field cut off in its value.
            &[0x08, 0x80],
            // A length-delimited field cut off in its length, and one
            // shorter than its length.
            &[0x2a, 0x80],
            &[0x2a, 0x05, 0x01],
            // A fixed32 field cut short.
            &[0x0d, 0x01],
            // A named_metrics entry whose key is cut off.
            &[0x42, 0x01, 0xff],
            // utilization entries: a key length cut off, a key shorter
            // than its length.
            &[0x2a, 0x02, 0x0a, 0x80],
            &[0x2a, 0x03, 0x0a, 0x05, 0x61],
            // An unknown wire type.
            &[0x0b],
        ];
        // An unknown double field is skipped.
        let mut valid = double(3, 9.0);
        valid.extend(double(1, 0.5));
        for report in malformed.iter().map(|m| m.to_vec()).chain([valid]) {
            let status = client
                .unary(
                    Request::new(Msg {
                        report,
                        ..Msg::default()
                    }),
                    "/edge.Svc/Report",
                    Codec::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::Aborted);
        }
        // Reports reach the policy after the calls end, in order.
        for _ in 0..100 {
            if REPORTS.with(|r| !r.borrow().is_empty()) {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let reports = REPORTS.with(|r| r.borrow().clone());
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0].cpu_utilization, 0.5);
    });
}
