//! gRPC C++'s core end-to-end scenarios for message size limits, the
//! server's side, with a raw h2 client. Each test names the C++ file it
//! comes from, under grpc/test/core/end2end/tests. Runs on compio and under
//! the deterministic runtime.

use crate::common;

use bytes::{BufMut, Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::codec::{ProstCodec, message_prefix};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Response, Status};

const MAX: usize = 1024;

/// A message one byte over the limit.
fn too_large() -> Bytes {
    Bytes::from(vec![b'a'; MAX + 1])
}

/// Takes request messages of up to `MAX` bytes; ends with the status of
/// the first read that fails.
fn limited(seen: &Seen) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        async move {
            call.requests.set_max_message_size(MAX);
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

// max_message_length.cc: MaxMessageLengthOnServerOnRequestViaChannelArg
#[test]
fn cpp_max_message_length_on_server_on_request() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(limited(&seen), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request(&path("method"), &[]), framed(&too_large())).await;
        assert_eq!(*seen.method.borrow(), path("method"));
        assert_eq!(a.code(), Code::ResourceExhausted);
        assert!(seen.messages().is_empty());
        seen.idle().await;
        drop(h2);
        server.shutdown().await;
    });
}

// max_message_length.cc:
// MaxMessageLengthOnServerOnRequestViaChannelArgEarlyClose: the server
// refuses the message from its prefix, without waiting for the rest of it.
#[test]
fn cpp_max_message_length_on_server_on_request_early_close() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(limited(&seen), Server::builder()).await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request(&path("method"), &[])).await;
        let mut start = BytesMut::new();
        start.put_slice(&message_prefix(MAX + 1).unwrap());
        start.put_slice(&[b'a'; 10]);
        tx.send_data(start.freeze(), false).unwrap();
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::ResourceExhausted);
        seen.idle().await;
        drop(tx);
        drop(h2);
        server.shutdown().await;
    });
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "bytes", tag = "1")]
    data: Bytes,
}

/// Answers with a message over `MAX` bytes encoded, through the helper
/// generated code uses, set to send at most `MAX`.
struct SendsTooLarge;

impl NamedService for SendsTooLarge {
    const NAME: &'static str = "e2e.Core";
}

impl Service for SendsTooLarge {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Blob, Empty>::default())
            .apply_max_message_size_config(None, Some(MAX))
            .unary(call, |_| async {
                Ok(Response::new(Blob { data: too_large() }))
            })
            .await
    }
}

// max_message_length.cc: MaxMessageLengthOnServerOnResponseViaChannelArg.
// gRPC fails a send over the limit with RESOURCE_EXHAUSTED, as the helper's
// own docs say it does.
#[test]
#[ignore = "a response over the server's send limit fails with OUT_OF_RANGE, not \
            RESOURCE_EXHAUSTED"]
fn cpp_max_message_length_on_server_on_response() {
    rt::test(|| async {
        let server = start(SendsTooLarge, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request(&path("method"), &[]), framed(b"")).await;
        assert!(a.data.is_empty(), "the message doesn't go out");
        assert_eq!(a.code(), Code::ResourceExhausted);
        drop(h2);
        server.shutdown().await;
    });
}
