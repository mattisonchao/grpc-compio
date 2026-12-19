//! A response message that fails to decode, or is over the size limit, with
//! the server's side of the stream still open. A raw h2 server sends it and
//! watches whether the client resets the stream (RST_STREAM).
//!
//! What gRPC C++, grpc-go and tonic do (observed on the wire; the expected
//! behaviour is what at least two of them do):
//!
//! - A unary call whose response fails to decode fails at once with
//!   INTERNAL, and the client resets the stream with CANCEL (grpc-go,
//!   tonic; gRPC C++ waits for the server's status).
//! - A message over the size limit fails the call at once with
//!   RESOURCE_EXHAUSTED (grpc-go, gRPC C++), and the client resets the
//!   stream (all three).
//! - In a streaming call, a message that fails to decode is an INTERNAL
//!   error from the response stream (grpc-go, tonic); the client need not
//!   reset the stream (tonic, gRPC C++ don't).

use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::{Code, Request, rt};

use crate::common;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "vec", tag = "1")]
    body: Vec<u8>,
}

type Codec = ProstCodec<Msg, Msg>;

/// A body that is not valid protobuf: field 1 claims 127 bytes and has 1.
const BAD: &[u8] = &[0x0a, 0x7f, 0x01];

/// The start of a message whose prefix claims 8 MiB, over the 4 MiB default.
fn big_start() -> Bytes {
    let mut out = vec![0u8; 5 + 1024];
    out[1..5].copy_from_slice(&(8u32 << 20).to_be_bytes());
    Bytes::from(out)
}

/// What the server saw: the reset of each call, if any, and when it came
/// after the response message went out.
type Resets = Rc<RefCell<Vec<Option<(h2::Reason, Duration)>>>>;

/// A server that answers every call with `first` as the start of its
/// response and leaves the response open for 2 s (or until the client
/// resets it), then ends it OK.
async fn serve(first: Bytes) -> (std::net::SocketAddr, Resets) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let resets: Resets = Rc::default();
    let seen = resets.clone();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            let (first, seen) = (first.clone(), seen.clone());
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                while let Some(Ok((_request, mut respond))) = conn.accept().await {
                    let (first, seen) = (first.clone(), seen.clone());
                    rt::spawn(async move {
                        let response = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let mut send = respond.send_response(response, false).unwrap();
                        let _ = send.send_data(first, false);
                        let start = rt::now();
                        let reset =
                            rt::timeout(Duration::from_secs(2), poll_fn(|cx| send.poll_reset(cx)))
                                .await;
                        match reset {
                            Ok(Ok(reason)) => {
                                seen.borrow_mut().push(Some((reason, rt::now() - start)))
                            }
                            _ => {
                                seen.borrow_mut().push(None);
                                let mut trailers = http::HeaderMap::new();
                                trailers.insert("grpc-status", "0".parse().unwrap());
                                let _ = send.send_trailers(trailers);
                            }
                        }
                    })
                    .detach();
                }
            })
            .detach();
        }
    })
    .detach();
    (addr, resets)
}

fn client(addr: std::net::SocketAddr) -> Client<grpc_compio::client::Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// Waits for the server to see the call end, and returns what it saw.
async fn reset_of(resets: &Resets) -> Option<(h2::Reason, Duration)> {
    loop {
        if let Some(seen) = resets.borrow().first() {
            return *seen;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
}

#[test]
fn a_unary_response_that_fails_to_decode_fails_at_once_and_resets() {
    rt::test(|| async {
        let (addr, resets) = serve(common::framed(BAD)).await;
        let c = client(addr);
        let start = rt::now();
        let result = c
            .unary(
                Request::new(Msg::default()),
                "/test.Decode/Unary",
                Codec::default(),
            )
            .await;
        let took = rt::now() - start;
        assert_eq!(result.unwrap_err().code(), Code::Internal);
        assert!(took < Duration::from_secs(1), "failed at once: {took:?}");
        let (reason, _) = reset_of(&resets).await.expect("the stream was reset");
        assert_eq!(reason, h2::Reason::CANCEL);
    });
}

#[test]
fn a_unary_response_over_the_limit_fails_at_once_and_resets() {
    rt::test(|| async {
        let (addr, resets) = serve(big_start()).await;
        let c = client(addr);
        let result = c
            .unary(
                Request::new(Msg::default()),
                "/test.Decode/Unary",
                Codec::default(),
            )
            .await;
        assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
        let (reason, after) = reset_of(&resets).await.expect("the stream was reset");
        assert_eq!(reason, h2::Reason::CANCEL);
        assert!(after < Duration::from_secs(1));
    });
}

#[test]
fn a_streamed_response_that_fails_to_decode_is_internal() {
    rt::test(|| async {
        let (addr, _resets) = serve(common::framed(BAD)).await;
        let c = client(addr);
        let requests = futures_util::stream::iter([Msg::default()]);
        let response = c
            .streaming(
                Request::new(requests),
                "/test.Decode/Stream",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut messages = response.into_inner();
        let start = rt::now();
        let result = messages.message().await;
        assert_eq!(result.unwrap_err().code(), Code::Internal);
        assert!(rt::now() - start < Duration::from_secs(1));
    });
}

#[test]
fn a_streamed_response_over_the_limit_fails_at_once_and_resets() {
    rt::test(|| async {
        let (addr, resets) = serve(big_start()).await;
        let c = client(addr);
        let requests = futures_util::stream::iter([Msg::default()]);
        let response = c
            .streaming(
                Request::new(requests),
                "/test.Decode/Stream",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut messages = response.into_inner();
        let result = messages.message().await;
        assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
        // Held, not dropped: the reset comes from the failure.
        let (_reason, after) = reset_of(&resets).await.expect("the stream was reset");
        assert!(after < Duration::from_secs(1));
        drop(messages);
    });
}
