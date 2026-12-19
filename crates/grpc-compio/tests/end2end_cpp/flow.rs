//! gRPC C++'s core end-to-end scenarios for write buffering and the
//! concurrent stream limit, ported to the server with a raw h2 client. Each
//! test names the C++ file it comes from, under
//! grpc/test/core/end2end/tests. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Status};

/// Reads every request message and ends the call with OK.
fn reads_all(seen: &Seen) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        async move {
            loop {
                match call.requests.next().await {
                    Ok(Some(message)) => seen.push(message),
                    Ok(None) => return guard.finish(Status::ok("")),
                    Err(status) => return guard.finish(status),
                }
            }
        }
    })
}

/// write_buffering.cc and write_buffering_at_end.cc: the client buffers
/// "hello world" and sends it together with what follows: "abc123", or the
/// end of the request. The server reads them apart.
async fn write_buffering(then: Option<&'static [u8]>) {
    let seen = Seen::default();
    let server = start(reads_all(&seen), Server::builder()).await;
    let h2 = connect(server.addr).await;
    let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "1M")])).await;
    let mut buffered = BytesMut::new();
    buffered.put(framed(b"hello world"));
    if let Some(then) = then {
        buffered.put(framed(then));
        tx.send_data(buffered.freeze(), false).unwrap();
        seen.read(2).await;
        tx.send_data(Bytes::new(), true).unwrap();
    } else {
        tx.send_data(buffered.freeze(), true).unwrap();
    }
    let a = read_answer(response).await;
    assert_eq!(a.code(), Code::Ok);
    assert_eq!(a.status().message(), "");
    assert_eq!(*seen.method.borrow(), path("foo"));
    assert_eq!(seen.ended().await, End::Finished, "not cancelled");
    let mut expected = vec![Bytes::from_static(b"hello world")];
    expected.extend(then.map(Bytes::from_static));
    assert_eq!(seen.messages(), expected);
    drop(h2);
    server.shutdown().await;
}

// write_buffering.cc: WriteBufferingWorks
#[test]
fn cpp_write_buffering() {
    rt::test(|| write_buffering(Some(b"abc123")));
}

// write_buffering_at_end.cc: WriteBufferingAtEnd
#[test]
fn cpp_write_buffering_at_end() {
    rt::test(|| write_buffering(None));
}

/// `/e2e.Core/foo` ends at once with UNIMPLEMENTED "xyz"; every other method
/// waits for `go` first.
fn held_until(seen: &Seen, go: &Trigger) -> Script {
    let seen = seen.clone();
    let go = go.clone();
    script(move |call| {
        let guard = seen.start(&call);
        let wait = (call.method() != path("foo")).then(|| go.clone());
        async move {
            if let Some(go) = wait {
                go.wait().await;
            }
            guard.finish(Status::unimplemented("xyz"))
        }
    })
}

/// max_concurrent_streams.cc: SimpleRequestBody.
async fn simple_request_body(h2: &mut h2::client::SendRequest<Bytes>) {
    let a = call(
        h2,
        request(&path("foo"), &[("grpc-timeout", "5S")]),
        Bytes::new(),
    )
    .await;
    assert_eq!(a.code(), Code::Unimplemented);
    assert_eq!(a.status().message(), "xyz");
}

/// Starts a call to `method` with `timeout` and ends its request.
async fn start_call(
    h2: &h2::client::SendRequest<Bytes>,
    method: &str,
    timeout: &str,
) -> h2::client::ResponseFuture {
    let (response, mut tx) = open(h2, request(&path(method), &[("grpc-timeout", timeout)])).await;
    tx.send_data(Bytes::new(), true).unwrap();
    response
}

/// Waits a little and checks the server has seen `n` calls, no more.
async fn calls_stay_at(seen: &Seen, n: usize) {
    rt::sleep(Duration::from_millis(100)).await;
    assert_eq!(seen.calls.get(), n);
}

// max_concurrent_streams.cc: MaxConcurrentStreams. With a limit of one
// stream, the second call waits for the first to end.
#[test]
fn cpp_max_concurrent_streams() {
    rt::test(|| async {
        let seen = Seen::default();
        let go = Trigger::default();
        let server = start(
            held_until(&seen, &go),
            Server::builder().max_concurrent_streams(1),
        )
        .await;
        let mut h2 = connect(server.addr).await;
        simple_request_body(&mut h2).await;
        simple_request_body(&mut h2).await;
        let c1 = start_call(&h2, "alpha", "1000S").await;
        let c2 = start_call(&h2, "beta", "1000S").await;
        calls_stay_at(&seen, 3).await;
        assert_eq!(*seen.method.borrow(), path("alpha"));
        go.fire();
        let a1 = read_answer(c1).await;
        assert_eq!(a1.code(), Code::Unimplemented);
        let a2 = read_answer(c2).await;
        assert_eq!(a2.code(), Code::Unimplemented);
        assert_eq!(a2.status().message(), "xyz");
        assert_eq!(seen.calls.get(), 4);
        assert_eq!(*seen.method.borrow(), path("beta"));
        drop(h2);
        server.shutdown().await;
    });
}

// max_concurrent_streams.cc: MaxConcurrentStreamsTimeoutOnFirst. The first
// call's deadline ends it, which lets the second one in.
#[test]
fn cpp_max_concurrent_streams_timeout_on_first() {
    rt::test(|| async {
        let seen = Seen::default();
        let go = Trigger::default();
        let server = start(
            held_until(&seen, &go),
            Server::builder().max_concurrent_streams(1),
        )
        .await;
        let mut h2 = connect(server.addr).await;
        simple_request_body(&mut h2).await;
        simple_request_body(&mut h2).await;
        let c1 = start_call(&h2, "alpha", "500m").await;
        let c2 = start_call(&h2, "beta", "1000S").await;
        let a1 = read_answer(c1).await;
        assert_eq!(a1.code(), Code::DeadlineExceeded);
        while seen.calls.get() < 4 {
            rt::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(*seen.method.borrow(), path("beta"));
        go.fire();
        let a2 = read_answer(c2).await;
        assert_eq!(a2.code(), Code::Unimplemented);
        assert_eq!(a2.status().message(), "xyz");
        drop(h2);
        server.shutdown().await;
    });
}
