//! A graceful shutdown with a grace (`Server::shutdown_grace`), as gRPC
//! C++'s `Server::Shutdown(deadline)`: calls that finish within it end
//! normally; past it, the calls still running are cancelled and the server
//! returns. With a raw h2 client, on compio and on compio-sim.

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Status};

/// Records the status of every call it sees end.
#[derive(Clone, Default)]
struct Statuses(Rc<RefCell<Vec<Code>>>);

impl CallObserver for Statuses {
    type Span = Statuses;

    fn on_start(&self, _call: &CallInfo<'_>) -> Self::Span {
        self.clone()
    }
}

impl CallSpan for Statuses {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.0.borrow_mut().push(status.code());
    }
}

/// Sends one message (when `stream`), then never ends.
fn never_ends(seen: &Seen, stream: bool) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        async move {
            if stream {
                call.responses.send_message(random(16, 1)).await.unwrap();
            }
            forever().await;
            guard.finish(Status::ok(""))
        }
    })
}

/// Waits for `go`, then ends the call with UNIMPLEMENTED "xyz".
fn answers_on(seen: &Seen, go: &Trigger) -> Script {
    let seen = seen.clone();
    let go = go.clone();
    script(move |call| {
        let guard = seen.start(&call);
        let go = go.clone();
        async move {
            go.wait().await;
            guard.finish(Status::unimplemented("xyz"))
        }
    })
}

/// Shuts `server` down on its own task; the task gives how long it took.
fn shut_down(server: Running) -> rt::JoinHandle<Duration> {
    rt::spawn(async move {
        let start = rt::now();
        server.shutdown().await;
        rt::now() - start
    })
}

async fn started(seen: &Seen) {
    while seen.calls.get() == 0 {
        rt::sleep(Duration::from_millis(1)).await;
    }
}

/// Asserts `err` is the stream reset the server sends a cancelled call.
fn is_cancel(err: h2::Error) {
    assert_eq!(err.reason(), Some(h2::Reason::CANCEL), "{err:?}");
}

/// A server-streaming call still running when the grace passes: the
/// handler is dropped, the stream reset with CANCEL, the observer sees
/// CANCELLED, and the server returns soon after the grace.
#[test]
fn a_call_still_running_at_the_grace_is_cancelled() {
    rt::test(|| async {
        let seen = Seen::default();
        let statuses = Statuses::default();
        let grace = Duration::from_millis(200);
        let server = start(
            never_ends(&seen, true),
            Server::builder()
                .shutdown_grace(grace)
                .observer(statuses.clone()),
        )
        .await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) =
            open(&h2, request(&path("stream"), &[("grpc-timeout", "30S")])).await;
        tx.send_data(Bytes::new(), true).unwrap();
        let mut body = response.await.unwrap().into_body();
        let mut buf = BytesMut::new();
        assert!(next_message(&mut body, &mut buf).await.is_some());
        let shutting = shut_down(server);
        rt::sleep(grace / 2).await;
        assert_eq!(seen.end.get(), End::Running, "the call has its grace");
        let err = loop {
            match body.data().await {
                Some(Ok(_)) => continue,
                Some(Err(err)) => break err,
                None => panic!("the stream ended without a reset"),
            }
        };
        is_cancel(err);
        assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
        let took = rt::timeout(Duration::from_secs(30), shutting)
            .await
            .expect("the server returns")
            .unwrap();
        assert!(took >= grace, "{took:?}");
        // Nowhere near the call's forever; slack for a loaded machine.
        assert!(took < grace + Duration::from_secs(10), "{took:?}");
        assert_eq!(*statuses.0.borrow(), [Code::Cancelled]);
    });
}

/// With a zero grace, a unary call that has sent nothing is reset at once.
#[test]
fn a_zero_grace_cancels_calls_at_once() {
    rt::test(|| async {
        let seen = Seen::default();
        let statuses = Statuses::default();
        let server = start(
            never_ends(&seen, false),
            Server::builder()
                .shutdown_grace(Duration::ZERO)
                .observer(statuses.clone()),
        )
        .await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) =
            open(&h2, request(&path("unary"), &[("grpc-timeout", "30S")])).await;
        tx.send_data(framed(b"hi"), true).unwrap();
        started(&seen).await;
        let shutting = shut_down(server);
        is_cancel(response.await.unwrap_err());
        assert_eq!(seen.ended().await, End::Cancelled);
        let took = rt::timeout(Duration::from_secs(30), shutting)
            .await
            .expect("the server returns")
            .unwrap();
        assert!(took < Duration::from_secs(10), "{took:?}");
        assert_eq!(*statuses.0.borrow(), [Code::Cancelled]);
    });
}

/// A call that finishes within the grace ends normally, and the server
/// returns as soon as it has, not at the grace.
#[test]
fn a_call_that_finishes_within_the_grace_ends_normally() {
    rt::test(|| async {
        let seen = Seen::default();
        let go = Trigger::default();
        let server = start(
            answers_on(&seen, &go),
            Server::builder().shutdown_grace(Duration::from_secs(60)),
        )
        .await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "30S")])).await;
        tx.send_data(Bytes::new(), true).unwrap();
        started(&seen).await;
        let shutting = shut_down(server);
        rt::sleep(Duration::from_millis(100)).await;
        go.fire();
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::Unimplemented);
        assert_eq!(a.status().message(), "xyz");
        assert_eq!(seen.ended().await, End::Finished, "not cancelled");
        drop(h2);
        let took = rt::timeout(Duration::from_secs(30), shutting)
            .await
            .expect("the server returns before the grace")
            .unwrap();
        // Well before the grace; slack for a loaded machine.
        assert!(took < Duration::from_secs(20), "{took:?}");
    });
}

/// The grace bounds a shutdown, it doesn't hold one: a server whose
/// connection has no calls returns at once.
#[test]
fn an_idle_server_returns_before_the_grace() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(
            never_ends(&seen, false),
            Server::builder().shutdown_grace(Duration::from_secs(60)),
        )
        .await;
        // A connection without calls.
        let _h2 = connect(server.addr).await;
        let took = rt::timeout(Duration::from_secs(30), shut_down(server))
            .await
            .expect("the server returns")
            .unwrap();
        // Well before the grace; slack for a loaded machine.
        assert!(took < Duration::from_secs(20), "{took:?}");
    });
}
