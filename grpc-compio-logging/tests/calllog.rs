//! Call logs end to end: the entries a server and a client log by their
//! rules (methods, events, payload limits), cancellation, and the JSON
//! form. Runs on compio and under the deterministic runtime.

mod common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_logging::LoggedChannel;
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

async fn setup(config: Config) -> (Running, Client<LoggedChannel<Channel>>, Memory, Memory) {
    let server_log = Memory::default();
    let client_log = Memory::default();
    let server =
        start(Server::builder().observer(CallLog::new(config.clone(), server_log.sink()))).await;
    let channel = CallLog::new(config, client_log.sink()).channel(server.channel());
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
        c.inner().inner().close();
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
        c.inner().inner().close();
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
        c.inner().inner().close();
        server.shutdown().await;
    });
}
