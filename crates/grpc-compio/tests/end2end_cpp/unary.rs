//! gRPC C++'s core end-to-end scenarios for single calls, ported to the
//! server with a raw h2 client. Each test names the C++ file it comes from,
//! under grpc/test/core/end2end/tests. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, Status};

/// A handler that answers UNIMPLEMENTED "xyz" without a message, as most C++
/// scenarios do, recording the call and its addresses.
fn unimplemented_xyz(seen: &Seen, addrs: &Rc<RefCell<Option<(SocketAddr, SocketAddr)>>>) -> Script {
    let seen = seen.clone();
    let addrs = addrs.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        let (headers, extensions) = call.take_parts();
        let req = Request::from_parts(
            grpc_compio::metadata::MetadataMap::from_headers(headers),
            extensions,
            (),
        );
        if let (Some(local), Some(remote)) = (req.local_addr(), req.remote_addr()) {
            *addrs.borrow_mut() = Some((local, remote));
        }
        async move { guard.finish(Status::unimplemented("xyz")) }
    })
}

// simple_request.cc
async fn simple_request_body(
    server_addr: SocketAddr,
    h2: &mut h2::client::SendRequest<Bytes>,
    seen: &Seen,
    addrs: &Rc<RefCell<Option<(SocketAddr, SocketAddr)>>>,
) {
    let a = call(
        h2,
        request(&path("foo"), &[("grpc-timeout", "1M")]),
        Bytes::new(),
    )
    .await;
    assert_eq!(a.status, 200);
    assert_eq!(a.code(), Code::Unimplemented);
    assert_eq!(a.status().message(), "xyz");
    assert_eq!(*seen.method.borrow(), path("foo"));
    assert_eq!(seen.ended().await, End::Finished, "not cancelled");
    let (local, peer) = addrs.borrow().expect("the call has its addresses");
    assert_eq!(local, server_addr);
    assert_ne!(local, peer);
    assert_eq!(local.ip(), peer.ip());
}

// simple_request.cc: SimpleRequest
#[test]
fn cpp_simple_request() {
    rt::test(|| async {
        let seen = Seen::default();
        let addrs = Rc::default();
        let server = start(unimplemented_xyz(&seen, &addrs), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        simple_request_body(server.addr, &mut h2, &seen, &addrs).await;
        assert_eq!(seen.calls.get(), 1);
        drop(h2);
        server.shutdown().await;
    });
}

// simple_request.cc: SimpleRequest10
#[test]
fn cpp_simple_request_10() {
    rt::test(|| async {
        let seen = Seen::default();
        let addrs = Rc::default();
        let server = start(unimplemented_xyz(&seen, &addrs), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        for _ in 0..10 {
            simple_request_body(server.addr, &mut h2, &seen, &addrs).await;
        }
        assert_eq!(seen.calls.get(), 10);
        drop(h2);
        server.shutdown().await;
    });
}

/// Reads one request message, waits for the end of the request, sends
/// `response` if any, and ends with `status`.
fn one_message_then(seen: &Seen, response: Option<Bytes>, status: Status, max: usize) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        let response = response.clone();
        let status = status.clone();
        async move {
            call.requests.set_max_decoding_message_size(max);
            let message = match call.requests.message().await {
                Ok(Some(m)) => m,
                Ok(None) => return guard.finish(Status::internal("no message")),
                Err(status) => return guard.finish(status),
            };
            seen.push(message);
            match call.requests.message().await {
                Ok(None) => {}
                Ok(Some(_)) => return guard.finish(Status::internal("two messages")),
                Err(status) => return guard.finish(status),
            }
            if let Some(response) = response
                && let Err(status) = call.responses.send_message(response).await
            {
                return guard.finish(status);
            }
            guard.finish(status)
        }
    })
}

const MIB: usize = 1024 * 1024;

// request_with_payload.cc
#[test]
fn cpp_request_with_payload() {
    rt::test(|| async {
        let seen = Seen::default();
        let service = one_message_then(&seen, None, Status::ok("xyz"), 4 * MIB);
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request(&path("foo"), &[("grpc-timeout", "30S")]),
            framed(b"hello world"),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert!(a.data.is_empty());
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.messages(), [Bytes::from_static(b"hello world")]);
        assert_eq!(seen.ended().await, End::Finished);
        drop(h2);
        server.shutdown().await;
    });
}

async fn request_response_with_payload(
    h2: &mut h2::client::SendRequest<Bytes>,
    seen: &Seen,
    request_slice: &Bytes,
    response_slice: &Bytes,
) {
    seen.messages.borrow_mut().clear();
    let (response, mut tx) = open(h2, request(&path("foo"), &[("grpc-timeout", "60S")])).await;
    send_body(&mut tx, framed(request_slice), true).await;
    let a = read_answer(response).await;
    assert_eq!(a.code(), Code::Ok);
    assert_eq!(a.messages(), std::slice::from_ref(response_slice));
    assert_eq!(seen.messages(), std::slice::from_ref(request_slice));
    assert_eq!(seen.ended().await, End::Finished);
}

// payload.cc: RequestResponseWithPayload
#[test]
fn cpp_payload() {
    rt::test(|| async {
        let seen = Seen::default();
        let request_slice = random(MIB, 1);
        let response_slice = random(MIB, 2);
        let service = one_message_then(
            &seen,
            Some(response_slice.clone()),
            Status::ok("xyz"),
            4 * MIB,
        );
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        request_response_with_payload(&mut h2, &seen, &request_slice, &response_slice).await;
        drop(h2);
        server.shutdown().await;
    });
}

// payload.cc: RequestResponseWithPayload10Times
#[test]
fn cpp_payload_10_times() {
    rt::test(|| async {
        let seen = Seen::default();
        let request_slice = random(MIB, 3);
        let response_slice = random(MIB, 4);
        let service = one_message_then(
            &seen,
            Some(response_slice.clone()),
            Status::ok("xyz"),
            4 * MIB,
        );
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        for _ in 0..10 {
            request_response_with_payload(&mut h2, &seen, &request_slice, &response_slice).await;
        }
        drop(h2);
        server.shutdown().await;
    });
}

// invoke_large_request.cc
#[test]
fn cpp_invoke_large_request() {
    rt::test(|| async {
        let size = 10 * MIB;
        let from_client = random(size, 5);
        let from_server = random(size, 6);
        let seen = Seen::default();
        let service = one_message_then(
            &seen,
            Some(from_server.clone()),
            Status::unimplemented("xyz"),
            size,
        );
        let server = start(service, Server::builder()).await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "5M")])).await;
        send_body(&mut tx, framed(&from_client), true).await;
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::Unimplemented);
        assert_eq!(a.status().message(), "xyz");
        assert!(a.trailers.is_some(), "the status follows the message");
        assert_eq!(a.messages(), [from_server]);
        assert_eq!(seen.messages(), [from_client]);
        assert_eq!(seen.ended().await, End::Finished);
        drop(h2);
        server.shutdown().await;
    });
}

// server_finishes_request.cc: the server ends the call while the client has
// not finished its request.
#[test]
fn cpp_server_finishes_request() {
    rt::test(|| async {
        let seen = Seen::default();
        let service = {
            let seen = seen.clone();
            script(move |call| {
                let guard = seen.start(&call);
                async move { guard.finish(Status::ok("xyz")) }
            })
        };
        let server = start(service, Server::builder()).await;
        let h2 = connect(server.addr).await;
        let (response, _tx) = open(&h2, request(&path("foo"), &[("grpc-timeout", "5S")])).await;
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::Ok);
        assert!(a.trailers.is_none(), "Trailers-Only");
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished);
        drop(h2);
        server.shutdown().await;
    });
}

/// A request for `path` with `authority` as its `:authority`.
fn request_to(authority: &str, path: &str) -> http::Request<()> {
    let mut req = request(path, &[("grpc-timeout", "30S")]);
    *req.uri_mut() = format!("http://{authority}{path}").parse().unwrap();
    req
}

// default_host.cc: a call to the server's own address.
#[test]
fn cpp_default_host() {
    rt::test(|| async {
        let seen = Seen::default();
        let addrs = Rc::default();
        let server = start(unimplemented_xyz(&seen, &addrs), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request_to(&server.addr.to_string(), &path("foo")),
            Bytes::new(),
        )
        .await;
        assert_eq!(a.code(), Code::Unimplemented);
        assert_eq!(a.status().message(), "xyz");
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished);
        assert!(addrs.borrow().is_some());
        drop(h2);
        server.shutdown().await;
    });
}

// call_host_override.cc: a call whose host is not the server's address.
#[test]
fn cpp_call_host_override() {
    rt::test(|| async {
        let seen = Seen::default();
        let addrs = Rc::default();
        let server = start(unimplemented_xyz(&seen, &addrs), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request_to("foo.test.google.fr:1234", &path("foo")),
            Bytes::new(),
        )
        .await;
        assert_eq!(a.code(), Code::Unimplemented);
        assert_eq!(a.status().message(), "xyz");
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished);
        drop(h2);
        server.shutdown().await;
    });
}
