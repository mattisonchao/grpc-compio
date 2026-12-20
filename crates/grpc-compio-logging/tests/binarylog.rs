//! Binary logs end to end: the entries a server and a client log for each
//! kind of call, filtered and truncated, and written to a file. Runs on
//! compio and on compio-sim.

mod common;

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use prost::Message as _;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_logging::binarylog::pb::grpc_log_entry::{EventType, Logger, Payload};
use grpc_compio_logging::binarylog::pb::{GrpcLogEntry, Metadata, address};
use grpc_compio_logging::binarylog::{BinaryLog, Filter};

const TARGET: &str = "grpc_compio::binarylog";

/// One side's binary log entries, decoded from the events' `grpc_log_entry`.
#[derive(Clone)]
struct Memory {
    logs: Logs,
    side: &'static str,
}

/// The entry an event carries, checked against the event's own fields.
fn decode(event: &LogEvent) -> GrpcLogEntry {
    let bytes = STANDARD
        .decode(event.field("grpc_log_entry").unwrap())
        .unwrap();
    let entry = GrpcLogEntry::decode(&bytes[..]).unwrap();
    assert_eq!(event.field("call_id"), Some(&*entry.call_id.to_string()));
    let sequence = entry.sequence_id_within_call.to_string();
    assert_eq!(event.field("sequence_id"), Some(&*sequence));
    let kind = EventType::try_from(entry.r#type).unwrap().as_str_name();
    assert_eq!(
        event.message,
        kind.strip_prefix("EVENT_TYPE_").unwrap().to_lowercase()
    );
    entry
}

impl Memory {
    fn mine(&self, event: &LogEvent) -> bool {
        event.field("logger") == Some(self.side)
    }

    fn peek(&self) -> Vec<GrpcLogEntry> {
        let events = self.logs.events(TARGET);
        events.iter().filter(|e| self.mine(e)).map(decode).collect()
    }

    /// The entries so far, once `calls` calls have ended. Each went to its
    /// call's span.
    async fn ended(&self, calls: usize) -> Vec<GrpcLogEntry> {
        settle(|| self.peek().iter().filter(|e| ends(e)).count() >= calls).await;
        let span = match self.side {
            "CLIENT" => "grpc.client",
            _ => "grpc.server",
        };
        let events = self.logs.take(TARGET, |e| self.mine(e));
        for event in &events {
            assert_eq!(event.span, Some(span), "{event:?}");
        }
        events.iter().map(decode).collect()
    }
}

fn ends(entry: &GrpcLogEntry) -> bool {
    entry.r#type == EventType::ServerTrailer as i32 || entry.r#type == EventType::Cancel as i32
}

fn kinds(entries: &[GrpcLogEntry]) -> Vec<EventType> {
    entries
        .iter()
        .map(|e| EventType::try_from(e.r#type).unwrap())
        .collect()
}

fn keys(metadata: &Option<Metadata>) -> Vec<String> {
    metadata
        .iter()
        .flat_map(|m| m.entry.iter().map(|e| e.key.clone()))
        .collect()
}

fn filter(s: &str) -> Filter {
    s.parse().unwrap()
}

/// A server and a client each logging into memory with `filter`.
async fn setup(logs: &Logs, filter_spec: &str) -> (Running, Client<Channel>, Memory, Memory) {
    logs.clear();
    let server_log = Memory {
        logs: logs.clone(),
        side: "SERVER",
    };
    let client_log = Memory {
        logs: logs.clone(),
        side: "CLIENT",
    };
    let server = start(Server::builder().observer(BinaryLog::new(filter(filter_spec)))).await;
    let channel = server
        .channel()
        .observer(BinaryLog::new(filter(filter_spec)));
    (server, Client::new(channel), server_log, client_log)
}

fn check_one_call(entries: &[GrpcLogEntry], logger: Logger) {
    let id = entries[0].call_id;
    assert_ne!(id, 0);
    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(entry.call_id, id, "{entry:?}");
        assert_eq!(entry.sequence_id_within_call, i as u64 + 1, "{entry:?}");
        assert_eq!(entry.logger, logger as i32, "{entry:?}");
        assert!(entry.timestamp.is_some());
    }
}

#[test]
fn unary_on_both_sides() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let (server, c, server_log, client_log) = setup(&logs, "*").await;
            let mut req = Request::new(num(7));
            req.metadata_mut()
                .insert("x-tag", MetadataValue::from_static("abc"));
            req.set_timeout(Duration::from_secs(30));
            c.unary(req, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();

            let want = [
                EventType::ClientHeader,
                EventType::ClientMessage,
                EventType::ClientHalfClose,
                EventType::ServerHeader,
                EventType::ServerMessage,
                EventType::ServerTrailer,
            ];
            for (entries, logger) in [
                (client_log.ended(1).await, Logger::Client),
                (server_log.ended(1).await, Logger::Server),
            ] {
                assert_eq!(kinds(&entries), want, "{logger:?}");
                check_one_call(&entries, logger);
                let Some(Payload::ClientHeader(header)) = &entries[0].payload else {
                    panic!("{:?}", entries[0]);
                };
                assert_eq!(header.method_name, "/test.Svc/Echo");
                assert_eq!(keys(&header.metadata), ["x-tag"], "{logger:?}");
                let timeout = header.timeout.unwrap();
                assert!(
                    timeout.seconds >= 29 && timeout.seconds <= 30,
                    "{timeout:?}"
                );
                for i in [1, 4] {
                    let Some(Payload::Message(m)) = &entries[i].payload else {
                        panic!("{:?}", entries[i]);
                    };
                    assert_eq!((m.length, &m.data), (2, &bytes(7)));
                    assert!(!entries[i].payload_truncated);
                }
                let Some(Payload::ServerHeader(head)) = &entries[3].payload else {
                    panic!("{:?}", entries[3]);
                };
                assert_eq!(keys(&head.metadata), ["x-head"], "{logger:?}");
                let Some(Payload::Trailer(trailer)) = &entries[5].payload else {
                    panic!("{:?}", entries[5]);
                };
                assert_eq!(trailer.status_code, 0);
                assert_eq!(keys(&trailer.metadata), Vec::<String>::new());
                match logger {
                    // The server logs the client's address and the authority.
                    Logger::Server => {
                        let peer = entries[0].peer.as_ref().unwrap();
                        assert_eq!(peer.r#type, address::Type::Ipv4 as i32);
                        assert_eq!(peer.address, "127.0.0.1");
                        assert_ne!(peer.ip_port, 0);
                        assert_eq!(header.authority, server.addr.to_string());
                    }
                    // The client logs the server's address in the server header
                    // only, as gRPC C++.
                    _ => {
                        let peer = entries[3].peer.as_ref().unwrap();
                        assert_eq!(peer.r#type, address::Type::Ipv4 as i32);
                        assert_eq!(peer.address, "127.0.0.1");
                        assert_eq!(peer.ip_port, u32::from(server.addr.port()));
                        let others = entries.iter().enumerate().filter(|(i, _)| *i != 3);
                        assert!(others.clone().all(|(_, e)| e.peer.is_none()));
                    }
                }
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn error_is_a_trailer_with_its_status() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let (server, c, server_log, client_log) = setup(&logs, "*").await;
            let err = c
                .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::NotFound);
            for (entries, logger) in [
                (client_log.ended(1).await, Logger::Client),
                (server_log.ended(1).await, Logger::Server),
            ] {
                // Trailers-Only: no server header.
                assert_eq!(
                    kinds(&entries),
                    [
                        EventType::ClientHeader,
                        EventType::ClientMessage,
                        EventType::ClientHalfClose,
                        EventType::ServerTrailer,
                    ],
                    "{logger:?}"
                );
                check_one_call(&entries, logger);
                let Some(Payload::Trailer(trailer)) = &entries[3].payload else {
                    panic!("{:?}", entries[3]);
                };
                assert_eq!(trailer.status_code, Code::NotFound as u32);
                assert_eq!(trailer.status_message, "nothing here");
                assert_eq!(keys(&trailer.metadata), ["x-trail"], "{logger:?}");
                // With no server header, a client logs the server's address in
                // the trailer, as gRPC C++.
                match logger {
                    Logger::Client => {
                        let peer = entries[3].peer.as_ref().unwrap();
                        assert_eq!(peer.ip_port, u32::from(server.addr.port()));
                    }
                    _ => assert!(entries[3].peer.is_none()),
                }
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn bidi_streaming() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let (server, c, server_log, client_log) = setup(&logs, "*").await;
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
            for (entries, logger) in [
                (client_log.ended(1).await, Logger::Client),
                (server_log.ended(1).await, Logger::Server),
            ] {
                check_one_call(&entries, logger);
                let messages = |kind: EventType| -> Vec<Vec<u8>> {
                    entries
                        .iter()
                        .filter(|e| e.r#type == kind as i32)
                        .map(|e| match &e.payload {
                            Some(Payload::Message(m)) => m.data.clone(),
                            other => panic!("{other:?}"),
                        })
                        .collect()
                };
                assert_eq!(messages(EventType::ClientMessage), [1, 2, 3].map(bytes));
                assert_eq!(messages(EventType::ServerMessage), [2, 4, 6].map(bytes));
                let k = kinds(&entries);
                assert_eq!(k[0], EventType::ClientHeader);
                assert_eq!(*k.last().unwrap(), EventType::ServerTrailer);
                let pos = |kind| k.iter().position(|x| *x == kind).unwrap();
                let last_client = k.iter().rposition(|x| *x == EventType::ClientMessage);
                assert!(
                    last_client.unwrap() < pos(EventType::ClientHalfClose),
                    "{k:?}"
                );
                assert!(
                    pos(EventType::ServerHeader) < pos(EventType::ServerMessage),
                    "{k:?}"
                );
            }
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
            let (server, c, server_log, client_log) = setup(&logs, "*").await;
            let response = c
                .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
                .await
                .unwrap();
            let mut s = response.into_inner();
            s.message().await.unwrap().unwrap();
            s.message().await.unwrap().unwrap();
            drop(s);
            for (entries, logger) in [
                (client_log.ended(1).await, Logger::Client),
                (server_log.ended(1).await, Logger::Server),
            ] {
                check_one_call(&entries, logger);
                let k = kinds(&entries);
                assert_eq!(*k.last().unwrap(), EventType::Cancel, "{logger:?}: {k:?}");
                assert!(!k.contains(&EventType::ServerTrailer), "{k:?}");
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn filter_picks_methods_and_truncates() {
    let (logs, _turn) = logs();
    rt::test(|| {
        let logs = logs.clone();
        async move {
            let (server, c, server_log, client_log) =
                setup(&logs, "test.Svc/*{h:0;m:1},-test.Svc/Fail").await;
            c.unary(Request::new(num(300)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            c.unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
                .await
                .unwrap_err();
            // A call after the excluded one, so the server has logged both.
            c.unary(Request::new(num(5)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            for log in [client_log, server_log] {
                let entries = log.ended(2).await;
                let ids: std::collections::BTreeSet<_> =
                    entries.iter().map(|e| e.call_id).collect();
                assert_eq!(ids.len(), 2, "only the Echo calls");
                for e in &entries {
                    match &e.payload {
                        Some(Payload::ClientHeader(h)) => {
                            assert_eq!(h.method_name, "/test.Svc/Echo");
                            assert!(keys(&h.metadata).is_empty());
                        }
                        Some(Payload::Message(m)) => {
                            assert_eq!(m.data.len(), 1);
                            assert_eq!(e.payload_truncated, m.length > 1);
                        }
                        Some(Payload::ServerHeader(h)) => {
                            assert!(keys(&h.metadata).is_empty());
                            assert!(e.payload_truncated, "x-head left out");
                        }
                        _ => {}
                    }
                }
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// A sink on a full disk records the first failed write, drops the
/// entries after it, and reports the failure on flush. Linux has
/// `/dev/full`.
#[cfg(target_os = "linux")]
/// `Filter::from_env` reads `GRPC_BINARY_LOG_FILTER`. The variable is set
/// for a child run of this test binary rather than in this process.
#[test]
fn filter_from_env() {
    use grpc_compio_logging::binarylog::{FILTER_ENV, Limits};

    if std::env::var_os("GRPC_COMPIO_TEST_CHILD").is_some() {
        let filter = Filter::from_env().unwrap().expect("the variable is set");
        assert!(filter.limits("/test.Svc/Echo").is_some());
        return;
    }
    if std::env::var_os(FILTER_ENV).is_none() {
        assert!(Filter::from_env().unwrap().is_none());
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "filter_from_env", "--test-threads=1"])
        .env("GRPC_COMPIO_TEST_CHILD", "1")
        .env(FILTER_ENV, "*")
        .status()
        .unwrap();
    assert!(status.success());

    assert_eq!(Limits::default(), Limits::FULL);
    let limits = Limits::new(10, 20);
    assert_eq!((limits.header_bytes, limits.message_bytes), (10, 20));
}

#[test]
fn binary_log_formats_and_exposes_its_filter() {
    let log = BinaryLog::new(filter("*"));
    assert!(format!("{log:?}").starts_with("BinaryLog"));
    assert!(log.filter().limits("/a.B/C").is_some());
}
