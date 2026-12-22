use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use super::*;
use crate::routing::{Lookup, Placement, Route, RouteKey, RouteRequest};
use crate::server::Server;

/// Records each event's message and fields.
#[derive(Clone, Default)]
struct Logged(Arc<Mutex<Vec<String>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl Subscriber for Logged {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        self.0.lock().unwrap().push(line.0);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[derive(Clone)]
struct Nowhere;

impl Placement for Nowhere {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Here
    }
}

/// A server of a slot that stops with an error is logged as it stops, while
/// the slot's other servers may serve on; the error is also the slot's.
#[test]
fn a_server_that_stops_with_an_error_is_logged() {
    crate::test_support::keep_a_second_dispatcher();
    let logged = Logged::default();
    let lines = logged.0.clone();
    let ended = tracing::subscriber::with_default(logged, || {
        crate::rt::block_on(async {
            // `route_by` without a slot: it fails as it starts serving.
            let router = Server::builder()
                .route_by(Nowhere, |_req: &RouteRequest<'_>| Route::Here)
                .fallback(Okay);
            let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            tcp.set_nonblocking(true).unwrap();
            let sockets = Sockets {
                requested: tcp.local_addr().unwrap(),
                tcp,
                udp: None,
            };
            let shutdown = Arc::new(Shutdown::default());
            serve_all(
                vec![(router, sockets)],
                crate::routing::SlotId::new(3),
                &shutdown,
            )
            .await
        })
    });
    assert!(matches!(ended, Err(Error::Config(_))), "{ended:?}");
    let lines = lines.lock().unwrap();
    assert!(
        lines
            .iter()
            .any(|line| line.contains("a server of the slot stopped") && line.contains("slot=3")),
        "{lines:?}"
    );
}

/// Answers every call with OK.
struct Okay;

impl crate::server::Service for Okay {
    async fn call(&self, _call: crate::server::Call) -> crate::Status {
        crate::Status::ok("")
    }
}
