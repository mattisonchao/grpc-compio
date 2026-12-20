//! Call logs end to end: the entries a server and a client log by their
//! rules (methods, events, payload limits), cancellation, and the JSON
//! form. Runs on compio and on compio-sim.

mod common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_logging::calllog::{CallLog, Config, EventKind, Events, LogEntry, Logger, Rule};

#[derive(Clone, Default)]
struct Memory(Rc<RefCell<Vec<LogEntry>>>);

impl Memory {
    fn sink(&self) -> impl Fn(LogEntry) + 'static {
        let entries = self.0.clone();
        move |entry| entries.borrow_mut().push(entry)
    }

    /// The entries so far, once `n` entries satisfy `done`.
    async fn when(&self, n: usize, done: impl Fn(&LogEntry) -> bool) -> Vec<LogEntry> {
        settle(|| self.0.borrow().iter().filter(|e| done(e)).count() >= n).await;
        std::mem::take(&mut self.0.borrow_mut())
    }
}

fn ends(e: &LogEntry) -> bool {
    matches!(e.kind, EventKind::ServerTrailer | EventKind::Cancel)
}

fn kinds(entries: &[LogEntry]) -> Vec<EventKind> {
    entries.iter().map(|e| e.kind).collect()
}

fn pattern(s: &str) -> grpc_compio_logging::calllog::MethodPattern {
    s.parse().unwrap()
}

async fn setup(config: Config) -> (Running, Client<Channel>, Memory, Memory) {
    let server_log = Memory::default();
    let client_log = Memory::default();
    let server =
        start(Server::builder().observer(CallLog::new(config.clone(), server_log.sink()))).await;
    let channel = server
        .channel()
        .observer(CallLog::new(config, client_log.sink()));
    (server, Client::new(channel), server_log, client_log)
}

#[test]
fn every_event_with_payloads() {
    rt::test(|| async {
        let all = Rule::all().payloads(usize::MAX, usize::MAX);
        let (server, c, server_log, client_log) =
            setup(Config::new().client(all.clone()).server(all)).await;
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        req.set_timeout(Duration::from_secs(30));
        c.unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        for (entries, logger) in [
            (client_log.when(1, ends).await, Logger::Client),
            (server_log.when(1, ends).await, Logger::Server),
        ] {
            assert_eq!(
                kinds(&entries),
                [
                    EventKind::ClientHeader,
                    EventKind::ClientMessage,
                    EventKind::ClientHalfClose,
                    EventKind::ServerHeader,
                    EventKind::ServerMessage,
                    EventKind::ServerTrailer,
                ],
                "{logger:?}"
            );
            for (i, e) in entries.iter().enumerate() {
                assert_eq!(e.call_id, entries[0].call_id);
                assert_eq!(e.sequence_id, i as u64 + 1);
                assert_eq!(e.logger, logger);
                assert_eq!(e.service_name, "test.Svc");
                assert_eq!(e.method_name, "Echo");
                assert!(!e.payload_truncated, "{e:?}");
            }
            let header = &entries[0];
            assert_eq!(header.payload.metadata, [("x-tag".into(), b"abc".to_vec())]);
            assert!(header.payload.timeout.unwrap() <= Duration::from_secs(30));
            assert_eq!(entries[1].payload.message.as_deref(), Some(&bytes(7)[..]));
            assert_eq!(
                entries[3].payload.metadata,
                [("x-head".into(), b"h".to_vec())]
            );
            assert_eq!(entries[5].payload.status_code, Some(Code::Ok));
            if logger == Logger::Server {
                assert_eq!(header.peer.unwrap().ip(), server.addr.ip());
                assert_eq!(header.authority.as_deref(), Some(&*server.addr.to_string()));
            } else {
                assert!(header.peer.is_none());
            }
            let json = header.to_json();
            assert_eq!(json["type"], "CLIENT_HEADER");
            assert_eq!(json["methodName"], "Echo");
            assert_eq!(json["payload"]["metadata"]["x-tag"], "abc");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn rules_pick_methods_events_and_limits() {
    rt::test(|| async {
        let headers_and_end: Events = [EventKind::ClientHeader, EventKind::ServerTrailer]
            .into_iter()
            .collect();
        let config = Config::new()
            .client(Rule::exclude([pattern("test.Svc/Fail")]))
            .client(Rule::all().events(headers_and_end).payloads(0, 0))
            .server(Rule::new([pattern("test.Svc/*")]).payloads(0, 1));
        let (server, c, server_log, client_log) = setup(config).await;
        let mut req = Request::new(num(300));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        c.unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        let client = client_log.when(1, ends).await;
        assert_eq!(
            kinds(&client),
            [EventKind::ClientHeader, EventKind::ServerTrailer],
            "only Echo, only two events"
        );
        assert_eq!(
            client.iter().map(|e| e.sequence_id).collect::<Vec<_>>(),
            [1, 2]
        );
        assert!(client[0].payload.metadata.is_empty());
        assert!(client[0].payload_truncated, "x-tag left out");

        let server_entries = server_log.when(2, ends).await;
        let fail: Vec<_> = server_entries
            .iter()
            .filter(|e| e.method_name == "Fail")
            .collect();
        assert_eq!(
            fail.iter().map(|e| e.kind).collect::<Vec<_>>(),
            [
                EventKind::ClientHeader,
                EventKind::ClientMessage,
                EventKind::ClientHalfClose,
                EventKind::ServerTrailer,
            ]
        );
        let trailer = fail.last().unwrap();
        assert_eq!(trailer.payload.status_code, Some(Code::NotFound));
        assert_eq!(
            trailer.payload.status_message.as_deref(),
            Some("nothing here")
        );
        assert!(trailer.payload_truncated, "x-trail left out");
        let message = server_entries
            .iter()
            .find(|e| e.method_name == "Echo" && e.kind == EventKind::ServerMessage)
            .unwrap();
        assert_eq!(message.payload.message_length, Some(bytes(300).len()));
        assert_eq!(message.payload.message.as_ref().unwrap().len(), 1);
        assert!(message.payload_truncated);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn cancel_ends_both_sides() {
    rt::test(|| async {
        let (server, c, server_log, client_log) =
            setup(Config::new().client(Rule::all()).server(Rule::all())).await;
        let response = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = response.into_inner();
        s.message().await.unwrap().unwrap();
        drop(s);
        for (entries, logger) in [
            (client_log.when(1, ends).await, Logger::Client),
            (server_log.when(1, ends).await, Logger::Server),
        ] {
            let k = kinds(&entries);
            assert_eq!(*k.last().unwrap(), EventKind::Cancel, "{logger:?}: {k:?}");
            assert!(!k.contains(&EventKind::ServerTrailer), "{k:?}");
            assert_eq!(entries.last().unwrap().to_json()["type"], "CANCEL");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

/// The names in the vendored `binarylog.proto` (gRFC A16's public schema):
/// its fields in JSON form (lowerCamelCase) and each enum's values.
struct Schema {
    fields: std::collections::BTreeSet<String>,
    enums: std::collections::BTreeMap<String, Vec<String>>,
}

impl Schema {
    fn load() -> Schema {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/proto/grpc/binlog/v1/binarylog.proto"
        );
        // A file of the source tree, on the host's disk.
        let text = grpc_compio::rt::on_the_real_disk(|| std::fs::read_to_string(path)).unwrap();
        let mut fields = std::collections::BTreeSet::new();
        let mut enums = std::collections::BTreeMap::<String, Vec<String>>::new();
        let mut current_enum: Option<String> = None;
        for line in text.lines().map(str::trim) {
            if line.starts_with("//") {
                continue;
            }
            if let Some(rest) = line.strip_prefix("enum ") {
                current_enum = Some(rest.trim_end_matches('{').trim().to_owned());
                continue;
            }
            if line.starts_with('}') {
                current_enum = None;
                continue;
            }
            let Some((decl, _)) = line.split_once('=') else {
                continue;
            };
            let words: Vec<&str> = decl.split_whitespace().collect();
            match (&current_enum, words.as_slice()) {
                (Some(name), [value]) => enums
                    .entry(name.clone())
                    .or_default()
                    .push(value.to_string()),
                (None, [.., _ty, field]) => {
                    fields.insert(camel(field));
                }
                _ => {}
            }
        }
        Schema { fields, enums }
    }

    /// The values of enum `name`, less `prefix`.
    fn values(&self, name: &str, prefix: &str) -> Vec<String> {
        self.enums[name]
            .iter()
            .map(|v| v.strip_prefix(prefix).unwrap().to_owned())
            .collect()
    }
}

fn camel(snake: &str) -> String {
    let mut out = String::new();
    let mut upper = false;
    for c in snake.chars() {
        if c == '_' {
            upper = true;
        } else if upper {
            out.extend(c.to_uppercase());
            upper = false;
        } else {
            out.push(c);
        }
    }
    out
}

/// Call-log names the binary log has no field for, or names differently;
/// every other key must be a `binarylog.proto` field's JSON name.
const CALL_LOG_ONLY: [&str; 4] = [
    // binarylog.proto: sequence_id_within_call.
    "sequenceId",
    // The binary log carries "/service/method" whole, as method_name.
    "serviceName",
    // The event's payload; the binary log has one field per payload kind.
    "payload",
    // binarylog.proto: Message.length.
    "messageLength",
];

fn check_names(schema: &Schema, json: &serde_json::Value, path: &str) {
    let serde_json::Value::Object(map) = json else {
        return;
    };
    for (key, value) in map {
        // Metadata keys are the call's own.
        if path.ends_with("metadata") {
            continue;
        }
        assert!(
            schema.fields.contains(key) || CALL_LOG_ONLY.contains(&key.as_str()),
            "{path}.{key} is not a binarylog.proto name"
        );
        check_names(schema, value, &format!("{path}.{key}"));
    }
}

/// Every call-log entry uses the public schema's names: each key is a
/// field of `binarylog.proto` in JSON form (or one of `CALL_LOG_ONLY`), and
/// `type`, `logger` and `peer.type` take its EventType, Logger and
/// Address.Type values without their prefixes.
#[test]
fn json_names_follow_the_binary_log_schema() {
    rt::test(|| async {
        let schema = Schema::load();
        let types = schema.values("EventType", "EVENT_TYPE_");
        let loggers = schema.values("Logger", "LOGGER_");
        let peers = schema.values("Type", "TYPE_");

        let all = Rule::all().payloads(usize::MAX, usize::MAX);
        let (server, c, server_log, client_log) =
            setup(Config::new().client(all.clone()).server(all)).await;
        // Every kind of event and payload: headers with metadata and a
        // timeout, messages, a half-close, an OK trailer and an error one.
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        req.set_timeout(Duration::from_secs(30));
        c.unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        c.unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        // And a cancel.
        let response = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = response.into_inner();
        s.message().await.unwrap().unwrap();
        drop(s);
        let mut entries = client_log.when(3, ends).await;
        entries.extend(server_log.when(3, ends).await);

        let mut seen_types = std::collections::BTreeSet::new();
        for e in &entries {
            let json = e.to_json();
            check_names(&schema, &json, "");
            let kind = json["type"].as_str().unwrap();
            assert!(types.iter().any(|t| t == kind), "type {kind}");
            seen_types.insert(kind.to_owned());
            let logger = json["logger"].as_str().unwrap();
            assert!(loggers.iter().any(|l| l == logger), "logger {logger}");
            if let Some(peer) = json.get("peer") {
                let kind = peer["type"].as_str().unwrap();
                assert!(peers.iter().any(|p| p == kind), "peer type {kind}");
            }
        }
        for kind in [
            "CLIENT_HEADER",
            "SERVER_HEADER",
            "CLIENT_MESSAGE",
            "SERVER_MESSAGE",
            "CLIENT_HALF_CLOSE",
            "SERVER_TRAILER",
            "CANCEL",
        ] {
            assert!(seen_types.contains(kind), "no {kind} entry: {seen_types:?}");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

/// Every status code by its gRPC name and `-bin` metadata in base64, in
/// the JSON form; the public types' `Debug`, `Display` and defaults; a
/// rule without methods; and the span's `Debug`.
#[test]
fn json_codes_binary_metadata_and_formatting() {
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

    rt::test(|| async {
        let log = Memory::default();
        let spans = Rc::new(RefCell::new(Vec::new()));
        let call_log = CallLog::new(Config::new().server(Rule::all()), log.sink());
        assert!(format!("{call_log:?}").starts_with("CallLog"));
        assert!(call_log.config().server_rule("/test.Svc/Echo").is_some());
        let server = start(Server::builder().observer(Probe(call_log, spans.clone()))).await;
        let c = Client::new(server.channel());
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let entries = log.when(1, ends).await;
        assert!(
            spans.borrow()[0].contains("logged: true"),
            "{:?}",
            spans.borrow()
        );

        let mut entry = entries.into_iter().find(ends).unwrap();
        entry.payload.metadata = vec![("x-raw-bin".to_owned(), vec![0xff, 0x00])];
        let names = [
            "OK",
            "CANCELLED",
            "UNKNOWN",
            "INVALID_ARGUMENT",
            "DEADLINE_EXCEEDED",
            "NOT_FOUND",
            "ALREADY_EXISTS",
            "PERMISSION_DENIED",
            "RESOURCE_EXHAUSTED",
            "FAILED_PRECONDITION",
            "ABORTED",
            "OUT_OF_RANGE",
            "UNIMPLEMENTED",
            "INTERNAL",
            "UNAVAILABLE",
            "DATA_LOSS",
            "UNAUTHENTICATED",
        ];
        for (n, name) in (0..).zip(names) {
            entry.payload.status_code = Some(Code::from(n));
            let json = entry.to_json();
            assert_eq!(json["payload"]["statusCode"], name);
            assert_eq!(json["payload"]["metadata"]["x-raw-bin"], "/wA=");
        }
        server.shutdown().await;
    });

    assert_eq!(EventKind::Cancel.to_string(), EventKind::Cancel.as_str());
    assert_eq!(Events::default(), Events::ALL);
    let config = Config::from_json(r#"{"server_rpc_events": [{}]}"#).unwrap();
    // A rule without methods matches none.
    assert!(config.server_rule("/any.Svc/Method").is_none());
}
