//! Call logs end to end: the events a server and a client log by their
//! rules (methods, events, payload limits), cancellation, and the fields
//! and spans of each event. Runs on compio and on compio-sim.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use common::*;
use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::Server;
use grpc_compio::{Request, rt};
use grpc_compio_logging::calllog::{CallLog, Config, EventKind, Events, Rule};

const TARGET: &str = "grpc_compio::calllog";

/// A call log event, read back from its fields.
#[derive(Debug)]
struct Entry {
    kind: String,
    call_id: u64,
    sequence_id: u64,
    service_name: String,
    method_name: String,
    authority: Option<String>,
    peer: Option<SocketAddr>,
    timeout: Option<Duration>,
    metadata: Vec<(String, String)>,
    status_code: Option<String>,
    status_message: Option<String>,
    message_length: Option<usize>,
    message: Option<Vec<u8>>,
    payload_truncated: bool,
    span: Option<&'static str>,
}

impl Entry {
    fn read(event: &LogEvent) -> Entry {
        let field = |name| event.field(name).map(str::to_owned);
        let metadata = match event.field("metadata") {
            Some(json) => {
                let value: serde_json::Value = serde_json::from_str(json).unwrap();
                value
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
                    .collect()
            }
            None => Vec::new(),
        };
        Entry {
            kind: event.message.clone(),
            call_id: field("call_id").unwrap().parse().unwrap(),
            sequence_id: field("sequence_id").unwrap().parse().unwrap(),
            service_name: field("service_name").unwrap(),
            method_name: field("method_name").unwrap(),
            authority: field("authority"),
            peer: field("peer").map(|p| p.parse().unwrap()),
            timeout: field("timeout_us").map(|t| Duration::from_micros(t.parse().unwrap())),
            metadata,
            status_code: field("status_code"),
            status_message: field("status_message"),
            message_length: field("message_length").map(|l| l.parse().unwrap()),
            message: field("message_data").map(|m| STANDARD.decode(m).unwrap()),
            payload_truncated: field("payload_truncated").as_deref() == Some("true"),
            span: event.span,
        }
    }
}

/// One side's call log entries.
#[derive(Clone)]
struct Memory {
    logs: Logs,
    side: &'static str,
}

impl Memory {
    fn mine(&self, event: &LogEvent) -> bool {
        event.field("logger") == Some(self.side)
    }

    /// The entries so far, once `n` of them satisfy `done`. Each went to
    /// its call's span.
    async fn when(&self, n: usize, done: impl Fn(&Entry) -> bool) -> Vec<Entry> {
        settle(|| {
            let events = self.logs.events(TARGET);
            let entries = events.iter().filter(|e| self.mine(e)).map(Entry::read);
            entries.filter(|e| done(e)).count() >= n
        })
        .await;
        let span = match self.side {
            "CLIENT" => "grpc.client",
            _ => "grpc.server",
        };
        let entries: Vec<_> = self
            .logs
            .take(TARGET, |e| self.mine(e))
            .iter()
            .map(Entry::read)
            .collect();
        for entry in &entries {
            assert_eq!(entry.span, Some(span), "{entry:?}");
        }
        entries
    }
}

fn ends(e: &Entry) -> bool {
    e.kind == "server_trailer" || e.kind == "cancel"
}

fn kinds(entries: &[Entry]) -> Vec<&str> {
    entries.iter().map(|e| e.kind.as_str()).collect()
}

fn pattern(s: &str) -> grpc_compio_logging::calllog::MethodPattern {
    s.parse().unwrap()
}

async fn setup(logs: &Logs, config: Config) -> (Running, Client<Channel>, Memory, Memory) {
    logs.clear();
    let memory = |side| Memory {
        logs: logs.clone(),
        side,
    };
    let server = start(Server::builder().observer(CallLog::new(config.clone()))).await;
    let channel = server.channel().observer(CallLog::new(config));
    (
        server,
        Client::new(channel),
        memory("SERVER"),
        memory("CLIENT"),
    )
}

#[test]
fn every_event_with_payloads() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let all = Rule::all().payloads(usize::MAX, usize::MAX);
            let (server, c, server_log, client_log) =
                setup(&logs, Config::new().client(all.clone()).server(all)).await;
            let mut req = Request::new(num(7));
            req.metadata_mut()
                .insert("x-tag", MetadataValue::from_static("abc"));
            req.set_timeout(Duration::from_secs(30));
            c.unary(req, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            for (entries, side) in [
                (client_log.when(1, ends).await, "client"),
                (server_log.when(1, ends).await, "server"),
            ] {
                assert_eq!(
                    kinds(&entries),
                    [
                        "client_header",
                        "client_message",
                        "client_half_close",
                        "server_header",
                        "server_message",
                        "server_trailer",
                    ],
                    "{side}"
                );
                for (i, e) in entries.iter().enumerate() {
                    assert_eq!(e.call_id, entries[0].call_id);
                    assert_eq!(e.sequence_id, i as u64 + 1);
                    assert_eq!(e.service_name, "test.Svc");
                    assert_eq!(e.method_name, "Echo");
                    assert!(!e.payload_truncated, "{e:?}");
                }
                let header = &entries[0];
                assert_eq!(header.metadata, [("x-tag".into(), "abc".into())]);
                assert!(header.timeout.unwrap() <= Duration::from_secs(30));
                assert_eq!(entries[1].message.as_deref(), Some(&bytes(7)[..]));
                assert_eq!(entries[1].message_length, Some(bytes(7).len()));
                assert_eq!(entries[3].metadata, [("x-head".into(), "h".into())]);
                assert_eq!(entries[5].status_code.as_deref(), Some("OK"));
                if side == "server" {
                    assert_eq!(header.peer.unwrap().ip(), server.addr.ip());
                    assert_eq!(header.authority.as_deref(), Some(&*server.addr.to_string()));
                } else {
                    // A client has the server's address in the server header.
                    assert!(header.peer.is_none());
                    assert_eq!(entries[3].peer, Some(server.addr));
                }
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn rules_pick_methods_events_and_limits() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let headers_and_end: Events = [EventKind::ClientHeader, EventKind::ServerTrailer]
                .into_iter()
                .collect();
            let config = Config::new()
                .client(Rule::exclude([pattern("test.Svc/Fail")]))
                .client(Rule::all().events(headers_and_end).payloads(0, 0))
                .server(Rule::new([pattern("test.Svc/*")]).payloads(0, 1));
            let (server, c, server_log, client_log) = setup(&logs, config).await;
            let mut req = Request::new(num(300));
            req.metadata_mut()
                .insert("x-tag", MetadataValue::from_static("abc"));
            c.unary(req, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            c.unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
                .await
                .unwrap_err();

            let client = client_log.when(1, ends).await;
            assert_eq!(
                kinds(&client),
                ["client_header", "server_trailer"],
                "only Echo, only two events"
            );
            assert_eq!(
                client.iter().map(|e| e.sequence_id).collect::<Vec<_>>(),
                [1, 2]
            );
            assert!(client[0].metadata.is_empty());
            assert!(client[0].payload_truncated, "x-tag left out");

            let server_entries = server_log.when(2, ends).await;
            let fail: Vec<_> = server_entries
                .iter()
                .filter(|e| e.method_name == "Fail")
                .collect();
            assert_eq!(
                fail.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
                [
                    "client_header",
                    "client_message",
                    "client_half_close",
                    "server_trailer",
                ]
            );
            let trailer = fail.last().unwrap();
            assert_eq!(trailer.status_code.as_deref(), Some("NOT_FOUND"));
            assert_eq!(trailer.status_message.as_deref(), Some("nothing here"));
            assert!(trailer.payload_truncated, "x-trail left out");
            let message = server_entries
                .iter()
                .find(|e| e.method_name == "Echo" && e.kind == "server_message")
                .unwrap();
            assert_eq!(message.message_length, Some(bytes(300).len()));
            assert_eq!(message.message.as_ref().unwrap().len(), 1);
            assert!(message.payload_truncated);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn cancel_ends_both_sides() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let (server, c, server_log, client_log) =
                setup(&logs, Config::new().client(Rule::all()).server(Rule::all())).await;
            let response = c
                .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
                .await
                .unwrap();
            let mut s = response.into_inner();
            s.message().await.unwrap().unwrap();
            drop(s);
            for (entries, side) in [
                (client_log.when(1, ends).await, "client"),
                (server_log.when(1, ends).await, "server"),
            ] {
                let k = kinds(&entries);
                assert_eq!(*k.last().unwrap(), "cancel", "{side}: {k:?}");
                assert!(!k.contains(&"server_trailer"), "{k:?}");
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// The public types' `Debug`, `Display` and defaults; a rule without
/// methods; and the span's `Debug`, which says whether the call is logged.
/// (Every code's name and `-bin` metadata in base64 are in the unit tests.)
#[test]
fn formatting_and_config() {
    use std::cell::RefCell;
    use std::rc::Rc;

    use grpc_compio::service::{CallInfo, CallObserver};
    use grpc_compio_logging::LogSpan;

    /// Formats each span it starts.
    struct Probe(CallLog, Rc<RefCell<Vec<String>>>);

    impl CallObserver for Probe {
        type Span = LogSpan;

        fn on_start(&self, call: &CallInfo<'_>) -> LogSpan {
            let span = self.0.on_start(call);
            self.1.borrow_mut().push(format!("{span:?}"));
            span
        }
    }

    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            logs.clear();
            let spans = Rc::new(RefCell::new(Vec::new()));
            let call_log = CallLog::new(Config::new().server(Rule::all()));
            assert!(format!("{call_log:?}").starts_with("CallLog"));
            assert!(call_log.config().server_rule("/test.Svc/Echo").is_some());
            let server = start(Server::builder().observer(Probe(call_log, spans.clone()))).await;
            let c = Client::new(server.channel());
            c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            let memory = Memory {
                logs: logs.clone(),
                side: "SERVER",
            };
            let entries = memory.when(1, ends).await;
            assert_eq!(entries.last().unwrap().status_code.as_deref(), Some("OK"));
            assert!(
                spans.borrow()[0].contains("logged: true"),
                "{:?}",
                spans.borrow()
            );
            c.inner().close();
            server.shutdown().await;
        }
    });

    assert_eq!(EventKind::Cancel.to_string(), EventKind::Cancel.as_str());
    assert_eq!(Events::default(), Events::ALL);
    let config = Config::from_json(r#"{"server_rpc_events": [{}]}"#).unwrap();
    // A rule without methods matches none.
    assert!(config.server_rule("/any.Svc/Method").is_none());
}
