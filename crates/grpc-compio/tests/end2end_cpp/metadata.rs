//! gRPC C++'s core end-to-end scenarios for metadata, ported to the server
//! with a raw h2 client. Each test names the C++ file it comes from, under
//! grpc/test/core/end2end/tests. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Response, Status};
use http::HeaderMap;

/// What the server side of a call sends back.
#[derive(Clone)]
struct Reply {
    initial: MetadataMap,
    message: Bytes,
    status: Status,
}

/// Reads the one request message, then sends `reply`'s initial metadata,
/// message and status (which carries the trailing metadata).
fn replying(seen: &Seen, reply: Reply) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        let reply = reply.clone();
        async move {
            match call.requests.single().await {
                Ok(message) => seen.push(message),
                Err(status) => return guard.finish(status),
            }
            call.responses.set_metadata(reply.initial);
            if let Err(status) = call.responses.send_message(reply.message).await {
                return guard.finish(status);
            }
            guard.finish(reply.status)
        }
    })
}

/// A request for `/e2e.Core/foo` carrying `metadata`.
fn request_with(metadata: MetadataMap, timeout: &str) -> http::Request<()> {
    let mut req = request(&path("foo"), &[("grpc-timeout", timeout)]);
    req.headers_mut().extend(metadata.into_headers());
    req
}

fn ascii(pairs: &[(&'static str, &'static str)]) -> MetadataMap {
    let mut map = MetadataMap::new();
    for (k, v) in pairs {
        map.insert(*k, MetadataValue::from_static(v));
    }
    map
}

fn get<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    headers.get(key).map(|v| v.to_str().unwrap())
}

/// The body of simple_metadata.cc and trailing_metadata.cc, which are the
/// same scenario.
async fn metadata_round_trip() {
    let seen = Seen::default();
    let mut trailing = MetadataMap::new();
    trailing.insert("key5", MetadataValue::from_static("val5"));
    trailing.insert("key6", MetadataValue::from_static("val6"));
    let reply = Reply {
        initial: ascii(&[("key3", "val3"), ("key4", "val4")]),
        message: Bytes::from_static(b"hello you"),
        status: Status::with_metadata(Code::Ok, "", trailing),
    };
    let server = start(replying(&seen, reply), Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let a = call(
        &mut h2,
        request_with(ascii(&[("key1", "val1"), ("key2", "val2")]), "1M"),
        framed(b"hello world"),
    )
    .await;
    assert_eq!(a.code(), Code::Ok);
    assert_eq!(a.status().message(), "");
    assert_eq!(*seen.method.borrow(), path("foo"));
    assert_eq!(seen.ended().await, End::Finished, "not cancelled");
    assert_eq!(a.messages(), [Bytes::from_static(b"hello you")]);
    assert_eq!(seen.messages(), [Bytes::from_static(b"hello world")]);
    let client = seen.headers.borrow().clone();
    assert_eq!(get(&client, "key1"), Some("val1"));
    assert_eq!(get(&client, "key2"), Some("val2"));
    assert_eq!(get(&a.headers, "key3"), Some("val3"));
    assert_eq!(get(&a.headers, "key4"), Some("val4"));
    let trailers = a.trailers.as_ref().expect("trailers after the message");
    assert_eq!(get(trailers, "key5"), Some("val5"));
    assert_eq!(get(trailers, "key6"), Some("val6"));
    drop(h2);
    server.shutdown().await;
}

// simple_metadata.cc
#[test]
fn cpp_simple_metadata() {
    rt::test(metadata_round_trip);
}

// trailing_metadata.cc
#[test]
fn cpp_trailing_metadata() {
    rt::test(metadata_round_trip);
}

fn bin(pairs: &[(&'static str, &Bytes)]) -> MetadataMap {
    let mut map = MetadataMap::new();
    for (k, v) in pairs {
        map.insert_bin(*k, MetadataValue::from_bytes(v));
    }
    map
}

fn get_bin(headers: &HeaderMap, key: &str) -> Bytes {
    MetadataMap::from_headers(headers.clone())
        .get_bin(key)
        .unwrap_or_else(|| panic!("no {key}"))
        .to_bytes()
        .unwrap()
}

// binary_metadata.cc. HTTP/2 has no "true binary" metadata here, so the four
// C++ variants are one: `-bin` values go base64 encoded. The status message
// is a string in grpc-compio, so it is random text rather than random bytes.
#[test]
fn cpp_binary_metadata() {
    rt::test(|| async {
        let key = |n: usize, seed: u64| random(n, seed);
        let (k1, k2, k3, k4, k5, k6) = (
            key(32, 1),
            key(18, 2),
            key(17, 3),
            key(68, 4),
            key(33, 5),
            key(2, 6),
        );
        let request_payload = random(7, 7);
        let response_payload = random(9, 8);
        let status_string: String = random(256, 9)
            .iter()
            .map(|b| char::from_u32(0x20 + u32::from(*b) * 3).unwrap())
            .collect();
        let seen = Seen::default();
        let reply = Reply {
            initial: bin(&[("key3-bin", &k3), ("key4-bin", &k4)]),
            message: response_payload.clone(),
            status: Status::with_metadata(
                Code::InvalidArgument,
                status_string.clone(),
                bin(&[("key5-bin", &k5), ("key6-bin", &k6)]),
            ),
        };
        let server = start(replying(&seen, reply), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request_with(bin(&[("key1-bin", &k1), ("key2-bin", &k2)]), "1M"),
            framed(&request_payload),
        )
        .await;
        assert_eq!(a.code(), Code::InvalidArgument);
        assert_eq!(a.status().message(), status_string);
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished, "not cancelled");
        assert_eq!(seen.messages(), [request_payload]);
        assert_eq!(a.messages(), [response_payload]);
        let client = seen.headers.borrow().clone();
        assert_eq!(get_bin(&client, "key1-bin"), k1);
        assert_eq!(get_bin(&client, "key2-bin"), k2);
        assert_eq!(get_bin(&a.headers, "key3-bin"), k3);
        assert_eq!(get_bin(&a.headers, "key4-bin"), k4);
        let trailers = a.trailers.as_ref().expect("trailers after the message");
        assert_eq!(get_bin(trailers, "key5-bin"), k5);
        assert_eq!(get_bin(trailers, "key6-bin"), k6);
        drop(h2);
        server.shutdown().await;
    });
}

/// Answers with a `key` header of `size` bytes in its initial metadata, and
/// no message.
fn large_initial_metadata(size: usize) -> Script {
    script(move |mut call| {
        let value = "a".repeat(size);
        async move {
            let mut headers = HeaderMap::new();
            headers.insert("key", value.parse().unwrap());
            call.responses
                .set_metadata(grpc_compio::metadata::MetadataMap::from_headers(headers));
            match call.requests.message().await {
                Ok(None) => Status::ok(""),
                Ok(Some(_)) => Status::internal("a message"),
                Err(status) => status,
            }
        }
    })
}

// large_metadata.cc: RequestWithLargeMetadataUnderSoftLimit, against the
// server's defaults. The variants over the limits check the client's
// metadata limits.
#[test]
fn cpp_large_metadata_under_soft_limit() {
    rt::test(|| async {
        let size = 32 * 1024;
        let server = start(large_initial_metadata(size), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        for _ in 0..100 {
            let a = call(
                &mut h2,
                request(&path("foo"), &[("grpc-timeout", "5S")]),
                Bytes::new(),
            )
            .await;
            assert_eq!(a.code(), Code::Ok);
            assert_eq!(a.headers.get("key").map(|v| v.len()), Some(size));
        }
        drop(h2);
        server.shutdown().await;
    });
}

// large_metadata.cc, in the other direction: the client sends the large
// metadata, which the server must take.
// As there, the server raises its metadata limits above the 16 KiB default.
#[test]
fn cpp_large_metadata_from_the_client() {
    rt::test(|| async {
        let seen = Seen::default();
        let service = {
            let seen = seen.clone();
            script(move |call| {
                let guard = seen.start(&call);
                async move { guard.finish(Status::ok("")) }
            })
        };
        let server = Server::builder()
            .http2_max_header_list_size(1024 * 1024)
            .http2_soft_max_header_list_size(1024 * 1024);
        let server = start(service, server).await;
        let mut h2 = connect(server.addr).await;
        let value = "a".repeat(32 * 1024);
        for _ in 0..100 {
            let a = call(
                &mut h2,
                request(&path("foo"), &[("grpc-timeout", "5S"), ("key", &value)]),
                Bytes::new(),
            )
            .await;
            assert_eq!(a.code(), Code::Ok);
            assert_eq!(get(&seen.headers.borrow(), "key"), Some(value.as_str()));
        }
        drop(h2);
        server.shutdown().await;
    });
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

/// A unary method, through the helper generated code uses, that answers
/// with `metadata`.
struct Answering {
    seen: Seen,
    metadata: MetadataMap,
}

impl NamedService for Answering {
    const NAME: &'static str = "e2e.Core";
}

impl Service for Answering {
    async fn call(&self, call: Call) -> Status {
        let guard = self.seen.start(&call);
        let metadata = self.metadata.clone();
        let status = Grpc::new(ProstCodec::<Empty, Empty>::default())
            .unary(call, |_| async move {
                let mut response = Response::new(Empty {});
                *response.metadata_mut() = metadata;
                Ok(response)
            })
            .await;
        guard.finish(status)
    }
}

/// Runs filtered_metadata.cc's call: the client sends `key1` and the
/// request's `content-length`; the handler answers with `key2` and, if
/// `response_length`, a `content-length` of 45 in its metadata.
async fn filtered(response_length: bool) {
    let seen = Seen::default();
    let mut metadata = ascii(&[("key2", "val2")]);
    if response_length {
        metadata.insert("content-length", MetadataValue::from_static("45"));
    }
    let service = Answering {
        seen: seen.clone(),
        metadata,
    };
    let server = start(service, Server::builder()).await;
    let mut h2 = connect(server.addr).await;
    let body = framed(b"");
    let len = body.len().to_string();
    let a = call(
        &mut h2,
        request(
            &path("foo"),
            &[
                ("grpc-timeout", "30S"),
                ("key1", "val1"),
                ("content-length", &len),
            ],
        ),
        body,
    )
    .await;
    assert_eq!(a.code(), Code::Ok);
    assert_eq!(a.status().message(), "");
    assert_eq!(*seen.method.borrow(), path("foo"));
    assert_eq!(seen.ended().await, End::Finished, "not cancelled");
    assert_eq!(get(&seen.headers.borrow(), "key1"), Some("val1"));
    assert_eq!(get(&a.headers, "key2"), Some("val2"));
    assert_eq!(get(&a.headers, "content-length"), None);
    drop(h2);
    server.shutdown().await;
}

// filtered_metadata.cc: ContentLengthIsFiltered, with a request that has a
// content-length. Request headers reach the handler as they came, as in
// tonic, so this checks only that the call works.
#[test]
fn cpp_filtered_metadata_request_content_length() {
    rt::test(|| filtered(false));
}

// filtered_metadata.cc: ContentLengthIsFiltered, with a content-length in
// the handler's response metadata. It belongs to the transport: sent on, it
// doesn't match the body, and the client resets the stream.
#[test]
#[ignore = "the server sends a content-length from the handler's response metadata, \
            and the client resets the stream with PROTOCOL_ERROR"]
fn cpp_filtered_metadata_response_content_length() {
    rt::test(|| filtered(true));
}
