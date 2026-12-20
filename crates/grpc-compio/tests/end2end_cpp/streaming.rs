//! gRPC C++'s core end-to-end scenarios for streaming calls, ported to the
//! server with a raw h2 client. Each test names the C++ file it comes from,
//! under grpc/test/core/end2end/tests. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use bytes::{Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::{Code, Status};

const HELLO: &[u8] = b"hello world";

/// The status in the trailers of `body`, once its messages are read.
async fn status_of(body: &mut h2::RecvStream, buf: &mut BytesMut) -> Status {
    assert_eq!(next_message(body, buf).await, None, "no more messages");
    let trailers = body.trailers().await.unwrap().expect("trailers");
    Status::from_header_map(&trailers).expect("a grpc-status")
}

/// client_streaming.cc: the server reads `messages` messages and ends the
/// call with UNIMPLEMENTED "xyz" while the client's request is still open;
/// a message the client sends after that goes nowhere.
async fn client_streaming(messages: usize) {
    let seen = Seen::default();
    let service = {
        let seen = seen.clone();
        script(move |mut call| {
            let guard = seen.start(&call);
            let seen = seen.clone();
            async move {
                for _ in 0..messages {
                    match call.requests.message().await {
                        Ok(Some(message)) => seen.push(message),
                        Ok(None) => return guard.finish(Status::internal("too few")),
                        Err(status) => return guard.finish(status),
                    }
                }
                guard.finish(Status::unimplemented("xyz"))
            }
        })
    };
    let server = start(service, Server::builder()).await;
    let h2 = connect(server.addr).await;
    let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "30S")])).await;
    for i in 0..messages {
        send_body(&mut tx, framed(HELLO), false).await;
        seen.read(i + 1).await;
    }
    let a = read_answer(response).await;
    assert_eq!(a.code(), Code::Unimplemented);
    assert_eq!(a.status().message(), "xyz");
    assert_eq!(seen.ended().await, End::Finished);
    let _ = tx.send_data(framed(HELLO), true);
    assert_eq!(seen.messages().len(), messages);
    assert!(seen.messages().iter().all(|m| m == HELLO));
    drop(h2);
    server.shutdown().await;
}

// client_streaming.cc: ClientStreaming0
#[test]
fn cpp_client_streaming_0() {
    rt::test(|| client_streaming(0));
}

// client_streaming.cc: ClientStreaming1
#[test]
fn cpp_client_streaming_1() {
    rt::test(|| client_streaming(1));
}

// client_streaming.cc: ClientStreaming3
#[test]
fn cpp_client_streaming_3() {
    rt::test(|| client_streaming(3));
}

// client_streaming.cc: ClientStreaming10
#[test]
fn cpp_client_streaming_10() {
    rt::test(|| client_streaming(10));
}

// client_streaming.cc: ClientStreaming30
#[test]
fn cpp_client_streaming_30() {
    rt::test(|| client_streaming(30));
}

/// server_streaming.cc: the client sends no message and ends its request;
/// the server sends `messages` messages and UNIMPLEMENTED "xyz".
async fn server_streaming(messages: usize) {
    let seen = Seen::default();
    let service = {
        let seen = seen.clone();
        script(move |mut call| {
            let guard = seen.start(&call);
            async move {
                for _ in 0..messages {
                    if let Err(status) =
                        call.responses.send_message(Bytes::from_static(HELLO)).await
                    {
                        return guard.finish(status);
                    }
                }
                guard.finish(Status::unimplemented("xyz"))
            }
        })
    };
    let server = start(service, Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let a = call(
        &mut h2,
        request(&path("foo"), &[("grpc-timeout", "1M")]),
        Bytes::new(),
    )
    .await;
    assert_eq!(a.messages().len(), messages);
    assert!(a.messages().iter().all(|m| m == HELLO));
    assert_eq!(a.code(), Code::Unimplemented);
    assert_eq!(a.status().message(), "xyz");
    assert_eq!(seen.ended().await, End::Finished);
    drop(h2);
    server.shutdown().await;
}

// server_streaming.cc: ServerStreaming
#[test]
fn cpp_server_streaming() {
    rt::test(|| server_streaming(1));
}

// server_streaming.cc: ServerStreamingEmptyStream
#[test]
fn cpp_server_streaming_empty_stream() {
    rt::test(|| server_streaming(0));
}

// server_streaming.cc: ServerStreaming10Messages
#[test]
fn cpp_server_streaming_10_messages() {
    rt::test(|| server_streaming(10));
}

/// ping_pong_streaming.cc: `messages` rounds of one message each way, then
/// the client ends its request and the server ends the call with
/// UNIMPLEMENTED "xyz".
async fn ping_pong(messages: usize) {
    let request_slice = random(20, 1);
    let response_slice = random(15, 2);
    let seen = Seen::default();
    let service = {
        let seen = seen.clone();
        let response_slice = response_slice.clone();
        script(move |mut call| {
            let guard = seen.start(&call);
            let seen = seen.clone();
            let response_slice = response_slice.clone();
            async move {
                loop {
                    match call.requests.message().await {
                        Ok(Some(message)) => seen.push(message),
                        Ok(None) => return guard.finish(Status::unimplemented("xyz")),
                        Err(status) => return guard.finish(status),
                    }
                    if let Err(status) = call.responses.send_message(response_slice.clone()).await {
                        return guard.finish(status);
                    }
                }
            }
        })
    };
    let server = start(service, Server::builder()).await;
    let h2 = connect(server.addr).await;
    let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "5S")])).await;
    send_body(&mut tx, framed(&request_slice), false).await;
    let mut body = response.await.unwrap().into_body();
    let mut buf = BytesMut::new();
    for i in 0..messages {
        if i > 0 {
            send_body(&mut tx, framed(&request_slice), false).await;
        }
        assert_eq!(
            next_message(&mut body, &mut buf).await,
            Some(response_slice.clone())
        );
    }
    send_body(&mut tx, Bytes::new(), true).await;
    let status = status_of(&mut body, &mut buf).await;
    assert_eq!(status.code(), Code::Unimplemented);
    assert_eq!(status.message(), "xyz");
    assert_eq!(seen.ended().await, End::Finished);
    assert_eq!(seen.messages().len(), messages);
    assert!(seen.messages().iter().all(|m| *m == request_slice));
    drop(h2);
    server.shutdown().await;
}

// ping_pong_streaming.cc: PingPongStreaming1
#[test]
fn cpp_ping_pong_streaming_1() {
    rt::test(|| ping_pong(1));
}

// ping_pong_streaming.cc: PingPongStreaming3
#[test]
fn cpp_ping_pong_streaming_3() {
    rt::test(|| ping_pong(3));
}

// ping_pong_streaming.cc: PingPongStreaming10
#[test]
fn cpp_ping_pong_streaming_10() {
    rt::test(|| ping_pong(10));
}

// ping_pong_streaming.cc: PingPongStreaming30
#[test]
fn cpp_ping_pong_streaming_30() {
    rt::test(|| ping_pong(30));
}

/// streaming_error_response.cc: the server sends "hello" and "world" and
/// waits; the client reads `read` of them and cancels. The handler is
/// dropped.
async fn streaming_error_response(read: usize) {
    let seen = Seen::default();
    let service = {
        let seen = seen.clone();
        script(move |mut call| {
            let guard = seen.start(&call);
            async move {
                for message in [&b"hello"[..], b"world"] {
                    if let Err(status) = call
                        .responses
                        .send_message(Bytes::from_static(message))
                        .await
                    {
                        return guard.finish(status);
                    }
                }
                forever().await;
                guard.finish(Status::internal("unreachable"))
            }
        })
    };
    let server = start(service, Server::builder()).await;
    let h2 = connect(server.addr).await;
    let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "5S")])).await;
    send_body(&mut tx, Bytes::new(), true).await;
    let mut body = response.await.unwrap().into_body();
    let mut buf = BytesMut::new();
    for expected in [&b"hello"[..], b"world"].into_iter().take(read) {
        assert_eq!(
            next_message(&mut body, &mut buf).await,
            Some(Bytes::from_static(expected)),
            "not the end of the stream"
        );
    }
    tx.send_reset(h2::Reason::CANCEL);
    assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
    drop(h2);
    server.shutdown().await;
}

// streaming_error_response.cc: StreamingErrorResponse
#[test]
fn cpp_streaming_error_response() {
    rt::test(|| streaming_error_response(2));
}

// streaming_error_response.cc: StreamingErrorResponseRequestStatusEarly and
// StreamingErrorResponseRequestStatusEarlyAndRecvMessageSeparately: the
// client cancels after the first message.
#[test]
fn cpp_streaming_error_response_request_status_early() {
    rt::test(|| streaming_error_response(1));
}
