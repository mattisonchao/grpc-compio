//! What the server tells a `tracing` subscriber when it turns a client
//! away: a connection past the slot's limit, a call shed past the memory
//! budget, a handler that panicked, a CONNECT to a slot out of range. A
//! subscriber of the test's own, for its thread, keeps every event.

use crate::common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::script::{open, path, script};
use common::{call, connect, framed, request};
use grpc_compio::routing::{Lookup, Placement, RouteKey};
use grpc_compio::server::{Call, LoadShed, Server};
use grpc_compio::{Code, Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::field::{Field, Visit};

/// Every event, as its fields in text.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<String>>>);

impl Capture {
    /// The events that mention `text`.
    fn with(&self, text: &str) -> Vec<String> {
        let events = self.0.lock().unwrap();
        events
            .iter()
            .filter(|e| e.contains(text))
            .cloned()
            .collect()
    }

    /// Waits until an event mentions `text`; that event.
    async fn wait_for(&self, text: &str) -> String {
        let found = rt::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(event) = self.with(text).pop() {
                    return event;
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        found.unwrap_or_else(|_| panic!("no event mentions {text:?}"))
    }
}

struct Fields(String);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Echoes the request message.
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

/// A connection past the slot's limit is refused with an event naming its
/// peer.
#[test]
fn a_refused_connection_is_logged_with_its_peer() {
    rt::test(|| async {
        let capture = Capture::default();
        let _default = tracing::subscriber::set_default(capture.clone());
        let server = common::start(echo(), Server::builder().max_connections(1)).await;
        let mut first = connect(server.addr).await;
        let answer = call(&mut first, request(&path("Echo"), &[]), framed(b"a")).await;
        assert_eq!(answer.code(), Code::Ok);
        let second = rt::TcpStream::connect(server.addr).await.unwrap();
        let local = second.local_addr();
        let event = capture.wait_for("most connections").await;
        assert!(event.contains(&format!("peer={local}")), "{event}");
        drop((first, second));
        server.shutdown().await;
    });
}

/// A call that arrives while the slot holds its memory budget is shed with
/// an event naming its peer.
#[test]
fn a_call_shed_past_the_memory_budget_is_logged() {
    rt::test(|| async {
        let capture = Capture::default();
        let _default = tracing::subscriber::set_default(capture.clone());
        // A handler that never reads holds its request's bytes.
        let hold = script(|_call: Call| async move {
            rt::sleep(Duration::from_secs(3600)).await;
            Status::ok("")
        });
        let shed = LoadShed::new().max_buffered_bytes(100);
        let server = common::start(hold, Server::builder().load_shed(shed)).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        let (held, mut tx) = open(&one, request(&path("Hold"), &[])).await;
        tx.send_data(framed(&[7; 95]), false).unwrap();
        // The slot holds the budget once the held call's bytes are read:
        // calls before that run (and hold nothing past their deadline).
        let shed = rt::timeout(Duration::from_secs(10), async {
            loop {
                let quick = [("grpc-timeout", "1m")];
                let answer = call(&mut two, request(&path("Quick"), &quick), Bytes::new()).await;
                if answer.code() == Code::ResourceExhausted {
                    return answer;
                }
            }
        })
        .await
        .expect("a call is shed");
        assert!(shed.status().message().contains("memory budget"));
        let event = capture.wait_for("call shed past the memory budget").await;
        assert!(event.contains("peer=127.0.0.1:"), "{event}");
        // The held call is reset, so the shutdown needn't wait for it.
        drop((held, tx, one, two));
        server.shutdown().await;
    });
}

/// A handler's panic is logged as an error with its method and message.
#[test]
fn a_handler_panic_is_logged_with_its_method() {
    rt::test(|| async {
        let capture = Capture::default();
        let _default = tracing::subscriber::set_default(capture.clone());
        let panics = script(|_call: Call| async move { panic!("the handler gave up") });
        let server = common::start(panics, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let answer = call(&mut h2, request(&path("Boom"), &[]), framed(b"x")).await;
        assert_eq!(answer.code(), Code::Unknown);
        let event = capture.wait_for("a handler panicked").await;
        assert!(event.contains("method=\"/e2e.Slot/Boom\""), "{event}");
        assert!(event.contains("the handler gave up"), "{event}");
        assert!(event.contains("propagate=false"), "{event}");
        drop(h2);
        server.shutdown().await;
    });
}

/// Places every key on slot 0.
#[derive(Clone, Copy)]
struct First;

impl Placement for First {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Here
    }
}

/// A CONNECT to a slot that isn't there is served where it arrives, with an
/// event naming the slot asked for and how many there are.
#[test]
fn a_connect_to_a_slot_out_of_range_is_logged() {
    rt::test(|| async {
        let capture = Capture::default();
        let of_slots = capture.clone();
        // Each slot answers with its own number: slot 0 is the one asked.
        let (handle, addrs) = common::on_own_ports(2, move |_slot| {
            // For the slot's thread, as long as it runs.
            std::mem::forget(tracing::subscriber::set_default(of_slots.clone()));
            Server::builder()
                .route_by(First, common::placements::shard_router)
                .add_service(echo())
        })
        .await;
        let addr = addrs[0];
        let mut stream = rt::TcpStream::connect(addr).await.unwrap();
        let target = format!("slot-9:{}", addr.port());
        let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        let mut reply = Vec::new();
        let mut byte = [0u8; 1];
        while !reply.ends_with(b"\r\n\r\n") && stream.read(&mut byte).await.unwrap() == 1 {
            reply.push(byte[0]);
        }
        assert_eq!(reply, b"HTTP/1.1 200 OK\r\nX-Slot-Id: 0\r\n\r\n");
        let event = capture.wait_for("can't steer to").await;
        assert!(
            event.contains("slot=9") && event.contains("slots=2"),
            "{event}"
        );
        drop(stream);
        common::stop_slots(handle).await;
    });
}

/// A forwarded call whose key the server it reached doesn't own either is
/// redirected, not forwarded again, with an event naming the owner, once
/// per server.
#[test]
fn a_forwarded_call_not_forwarded_again_is_logged() {
    use crate::forward::{Codec, Seen, To, client_of, keyed, serve, stop, target, text};
    use grpc_compio::server::RemoteCalls;

    rt::test(|| async {
        let capture = Capture::default();
        let on_slot = capture.clone();
        let seen = Arc::new(Seen::default());
        let elsewhere = To(Some(target("127.0.0.1:9".parse().unwrap())));
        let far = serve("far", elsewhere, &seen, move |server| {
            // For the slot's thread, as long as it runs.
            std::mem::forget(tracing::subscriber::set_default(on_slot.clone()));
            server.remote_calls(RemoteCalls::Forward)
        })
        .await;
        let client = client_of(&far);
        for _ in 0..2 {
            let mut marked = keyed(text("x"));
            marked
                .metadata_mut()
                .insert("grpc-compio-forwarded", "1".parse().unwrap());
            let status = client
                .unary(marked, "/fw.Svc/Echo", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        }
        let event = capture.wait_for("not forwarded twice").await;
        assert!(event.contains("127.0.0.1:9"), "{event}");
        assert_eq!(capture.with("not forwarded twice").len(), 1, "warned once");
        client.inner().close();
        stop([far]).await;
    });
}
