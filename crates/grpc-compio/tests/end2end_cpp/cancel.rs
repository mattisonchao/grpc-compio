//! gRPC C++'s core end-to-end scenarios for cancellation and deadlines, the
//! server's side, with a raw h2 client: the client resets the stream
//! (cancel), or lets its `grpc-timeout` pass (deadline). Each test names the
//! C++ file it comes from, under grpc/test/core/end2end/tests. Runs on
//! compio and under the deterministic runtime.

use crate::common;

use bytes::{Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::Call;
use grpc_compio::server::Server;
use grpc_compio::{Code, Status};

/// How the client ends the call.
#[derive(Clone, Copy, Debug)]
enum Mode {
    /// It resets the stream with CANCEL.
    Cancel,
    /// It waits for its deadline, which the server enforces.
    Deadline,
}

impl Mode {
    /// The call's `grpc-timeout`: long when the client cancels, short when
    /// the deadline is what ends the call.
    fn timeout(self) -> &'static str {
        match self {
            Mode::Cancel => "20S",
            Mode::Deadline => "500m",
        }
    }
}

/// Answers `/e2e.Core/check` with OK at once, and hands every other call to
/// `handler`, so a test can check the connection still serves calls.
fn checked<F, Fut>(handler: F) -> Script
where
    F: Fn(Call) -> Fut + 'static,
    Fut: std::future::Future<Output = Status> + 'static,
{
    script(move |call| {
        let check = call.path() == path("check");
        let handling = (!check).then(|| handler(call));
        async move {
            match handling {
                Some(handling) => handling.await,
                None => Status::ok(""),
            }
        }
    })
}

/// A call to `/e2e.Core/check` on `h2`, which must succeed.
async fn check(h2: &mut h2::client::SendRequest<Bytes>) {
    let a = call(h2, request(&path("check"), &[]), Bytes::new()).await;
    assert_eq!(a.code(), Code::Ok, "the connection still serves calls");
}

/// Reads one message, sends one of 1024 bytes, waits for `go` if there is
/// one and sends another, then waits for the call to end under it.
fn read_send_hold(seen: &Seen, go: Option<Trigger>) -> Script {
    let seen = seen.clone();
    checked(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        let go = go.clone();
        async move {
            match call.requests.message().await {
                Ok(Some(message)) => seen.push(message),
                Ok(None) => return guard.finish(Status::internal("no message")),
                Err(status) => return guard.finish(status),
            }
            if let Err(status) = call.responses.send_message(random(1024, 11)).await {
                return guard.finish(status);
            }
            if let Some(go) = go {
                go.wait().await;
                if let Err(status) = call.responses.send_message(random(1024, 12)).await {
                    return guard.finish(status);
                }
            }
            forever().await;
            unreachable!()
        }
    })
}

/// The status the server ended a call with, read from its trailers.
async fn status_of(body: &mut h2::RecvStream) -> Status {
    let mut buf = BytesMut::new();
    while next_message(body, &mut buf).await.is_some() {}
    let trailers = body.trailers().await.unwrap().expect("trailers");
    Status::from_header_map(&trailers).expect("a grpc-status")
}

/// cancel_after_accept.cc and cancel_after_client_done.cc: the server has
/// taken the call, read its message and answered one, and waits for the
/// call to end. `close` ends the request first.
async fn after_accept(mode: Mode, close: bool) {
    let seen = Seen::default();
    let server = start(read_send_hold(&seen, None), Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let req = request(&path("method"), &[("grpc-timeout", mode.timeout())]);
    let (response, mut tx) = open(&h2, req).await;
    send_body(&mut tx, framed(&random(1024, 10)), close).await;
    seen.read(1).await;
    let response = response.await.unwrap();
    let mut body = response.into_body();
    let mut buf = BytesMut::new();
    assert_eq!(
        next_message(&mut body, &mut buf).await,
        Some(random(1024, 11))
    );
    match mode {
        Mode::Cancel => tx.send_reset(h2::Reason::CANCEL),
        Mode::Deadline => {
            assert_eq!(status_of(&mut body).await.code(), Code::DeadlineExceeded)
        }
    }
    assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
    assert_eq!(seen.messages(), [random(1024, 10)]);
    check(&mut h2).await;
    drop(h2);
    server.shutdown().await;
}

// cancel_after_accept.cc: CancelAfterAccept
#[test]
fn cpp_cancel_after_accept() {
    rt::test(|| after_accept(Mode::Cancel, false));
}

// cancel_after_accept.cc: DeadlineAfterAccept
#[test]
fn cpp_cancel_after_accept_deadline() {
    rt::test(|| after_accept(Mode::Deadline, false));
}

// cancel_after_client_done.cc: CancelAfterClientDone
#[test]
fn cpp_cancel_after_client_done() {
    rt::test(|| after_accept(Mode::Cancel, true));
}

// cancel_after_client_done.cc: DeadlineAfterClientDone
#[test]
fn cpp_cancel_after_client_done_deadline() {
    rt::test(|| after_accept(Mode::Deadline, true));
}

/// cancel_after_round_trip.cc: after one message each way, the client
/// cancels (or the deadline passes) while the server sends a second.
async fn after_round_trip(mode: Mode) {
    let seen = Seen::default();
    let go = Trigger::default();
    let server = start(read_send_hold(&seen, Some(go.clone())), Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let req = request(&path("method"), &[("grpc-timeout", mode.timeout())]);
    let (response, mut tx) = open(&h2, req).await;
    send_body(&mut tx, framed(&random(100, 10)), false).await;
    let mut body = response.await.unwrap().into_body();
    let mut buf = BytesMut::new();
    assert_eq!(
        next_message(&mut body, &mut buf).await,
        Some(random(1024, 11))
    );
    match mode {
        Mode::Cancel => {
            tx.send_reset(h2::Reason::CANCEL);
            go.fire();
        }
        Mode::Deadline => {
            go.fire();
            assert_eq!(
                next_message(&mut body, &mut buf).await,
                Some(random(1024, 12))
            );
            assert_eq!(status_of(&mut body).await.code(), Code::DeadlineExceeded);
        }
    }
    assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
    check(&mut h2).await;
    drop(h2);
    server.shutdown().await;
}

// cancel_after_round_trip.cc: CancelAfterRoundTrip
#[test]
fn cpp_cancel_after_round_trip() {
    rt::test(|| after_round_trip(Mode::Cancel));
}

// cancel_after_round_trip.cc: DeadlineAfterRoundTrip
#[test]
fn cpp_cancel_after_round_trip_deadline() {
    rt::test(|| after_round_trip(Mode::Deadline));
}

/// Reads every request message, then waits for the call to end under it:
/// the server never answers.
fn never_answers(seen: &Seen) -> Script {
    let seen = seen.clone();
    checked(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        async move {
            loop {
                match call.requests.message().await {
                    Ok(Some(message)) => seen.push(message),
                    Ok(None) => break,
                    Err(status) => return guard.finish(status),
                }
            }
            forever().await;
            unreachable!()
        }
    })
}

/// cancel_after_invoke.cc: CancelAfterInvoke`n` and DeadlineAfterInvoke`n`.
/// The client sends its headers (3), a message (4), and ends the request
/// (5, 6; 6 also waits for a message, which changes nothing on the wire),
/// then cancels or waits for its deadline. The server never answers.
async fn after_invoke(mode: Mode, n: u8) {
    let seen = Seen::default();
    let server = start(never_answers(&seen), Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let req = request(&path("method"), &[("grpc-timeout", mode.timeout())]);
    let (response, mut tx) = open(&h2, req).await;
    if n >= 4 {
        send_body(&mut tx, framed(&random(1024, 10)), n >= 5).await;
    }
    match mode {
        Mode::Cancel => {
            tx.send_reset(h2::Reason::CANCEL);
            drop(response);
            seen.idle().await;
            assert_ne!(seen.end.get(), End::Finished);
        }
        Mode::Deadline => {
            let a = read_answer(response).await;
            assert_eq!(a.code(), Code::DeadlineExceeded);
            assert!(a.data.is_empty());
            assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
            if n >= 4 {
                assert_eq!(seen.messages(), [random(1024, 10)]);
            }
        }
    }
    check(&mut h2).await;
    seen.idle().await;
    drop(h2);
    server.shutdown().await;
}

// cancel_after_invoke.cc: CancelAfterInvoke3
#[test]
fn cpp_cancel_after_invoke_3() {
    rt::test(|| after_invoke(Mode::Cancel, 3));
}

// cancel_after_invoke.cc: CancelAfterInvoke4
#[test]
fn cpp_cancel_after_invoke_4() {
    rt::test(|| after_invoke(Mode::Cancel, 4));
}

// cancel_after_invoke.cc: CancelAfterInvoke5
#[test]
fn cpp_cancel_after_invoke_5() {
    rt::test(|| after_invoke(Mode::Cancel, 5));
}

// cancel_after_invoke.cc: CancelAfterInvoke6
#[test]
fn cpp_cancel_after_invoke_6() {
    rt::test(|| after_invoke(Mode::Cancel, 6));
}

// cancel_after_invoke.cc: DeadlineAfterInvoke3
#[test]
fn cpp_cancel_after_invoke_3_deadline() {
    rt::test(|| after_invoke(Mode::Deadline, 3));
}

// cancel_after_invoke.cc: DeadlineAfterInvoke4
#[test]
fn cpp_cancel_after_invoke_4_deadline() {
    rt::test(|| after_invoke(Mode::Deadline, 4));
}

// cancel_after_invoke.cc: DeadlineAfterInvoke5
#[test]
fn cpp_cancel_after_invoke_5_deadline() {
    rt::test(|| after_invoke(Mode::Deadline, 5));
}

// cancel_after_invoke.cc: DeadlineAfterInvoke6
#[test]
fn cpp_cancel_after_invoke_6_deadline() {
    rt::test(|| after_invoke(Mode::Deadline, 6));
}

/// cancel_before_invoke.cc: the client cancels a call it has only just
/// started. On the wire, its headers, maybe a message and the end of the
/// request, then a reset, all at once: the server must not leave a handler
/// behind, nor answer.
async fn before_invoke(message: bool, close: bool) {
    let seen = Seen::default();
    let server = start(never_answers(&seen), Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let mut send = h2.clone().ready().await.unwrap();
    let req = request(&path("method"), &[]);
    let (response, mut tx) = send.send_request(req, !message && close).unwrap();
    if message {
        tx.send_data(framed(&random(1024, 10)), close).unwrap();
    }
    tx.send_reset(h2::Reason::CANCEL);
    let err = response.await.expect_err("the call is reset");
    assert_eq!(err.reason(), Some(h2::Reason::CANCEL));
    check(&mut h2).await;
    seen.idle().await;
    assert_ne!(seen.end.get(), End::Finished);
    drop(h2);
    server.shutdown().await;
}

// cancel_before_invoke.cc: CancelBeforeInvoke1 and 2 (only the headers go
// out before the reset)
#[test]
fn cpp_cancel_before_invoke_2() {
    rt::test(|| before_invoke(false, false));
}

// cancel_before_invoke.cc: CancelBeforeInvoke3
#[test]
fn cpp_cancel_before_invoke_3() {
    rt::test(|| before_invoke(true, false));
}

// cancel_before_invoke.cc: CancelBeforeInvoke4, 5 and 6
#[test]
fn cpp_cancel_before_invoke_4() {
    rt::test(|| before_invoke(true, true));
}
