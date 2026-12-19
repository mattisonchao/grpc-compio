//! gRPC C++'s core end-to-end scenarios for deadlines, the server's side,
//! with a raw h2 client. Each test names the C++ file it comes from, under
//! grpc/test/core/end2end/tests. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Status};

/// Records the call and never answers or reads: the call ends under it.
fn idle_handler(seen: &Seen) -> Script {
    let seen = seen.clone();
    script(move |call| {
        let guard = seen.start(&call);
        async move {
            forever().await;
            guard.finish(Status::internal("unreachable"))
        }
    })
}

// negative_deadline.cc: a deadline already passed. On the wire the closest
// is a zero `grpc-timeout`; the call fails without reaching the handler.
#[test]
fn cpp_negative_deadline() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(idle_handler(&seen), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request(&path("method"), &[("grpc-timeout", "0S")]),
            Bytes::new(),
        )
        .await;
        assert_eq!(a.code(), Code::DeadlineExceeded);
        assert_eq!(seen.calls.get(), 0, "the handler never runs");
        drop(h2);
        server.shutdown().await;
    });
}

// timeout_before_request_call.cc: TimeoutBeforeRequestCall (and its
// WithRegisteredMethod twin): the deadline passes while the server has not
// taken the call up. Here the handler starts but never reads; the client
// still gets DEADLINE_EXCEEDED, and the handler is dropped.
#[test]
fn cpp_timeout_before_request_call() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(idle_handler(&seen), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request(&path("foo"), &[("grpc-timeout", "1S")]),
            Bytes::new(),
        )
        .await;
        assert_eq!(a.code(), Code::DeadlineExceeded);
        assert_eq!(seen.ended().await, End::Cancelled);
        drop(h2);
        server.shutdown().await;
    });
}

// timeout_before_request_call.cc:
// TimeoutBeforeRequestCallWithRegisteredMethodWithPayload: as above, with a
// 10 MiB request the handler never reads, so most of it waits on flow
// control when the deadline passes.
#[test]
fn cpp_timeout_before_request_call_with_payload() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(idle_handler(&seen), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "1S")])).await;
        let sending = rt::spawn(async move {
            send_body(&mut tx, framed(&random(10 * 1024 * 1024, 1)), true).await;
        });
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::DeadlineExceeded);
        assert_eq!(seen.ended().await, End::Cancelled);
        sending.await.unwrap();
        check_serves(&mut h2, &seen).await;
        drop(h2);
        server.shutdown().await;
    });
}

/// The connection still takes calls: one more, which also times out.
async fn check_serves(h2: &mut h2::client::SendRequest<Bytes>, seen: &Seen) {
    let a = call(
        h2,
        request(&path("foo"), &[("grpc-timeout", "10m")]),
        Bytes::new(),
    )
    .await;
    assert_eq!(a.code(), Code::DeadlineExceeded);
    seen.idle().await;
}
