//! A request message that fails to decode, or is over the size limit, with
//! the client's side of the stream still open. A raw h2 client sends it and
//! watches what comes back: the status, and whether the server resets the
//! stream (RST_STREAM) so the client stops sending.
//!
//! What gRPC C++, grpc-go and tonic do (observed on the wire; the expected
//! behaviour is what at least two of them do):
//!
//! - A unary call's request that fails to decode ends the call at once with
//!   INTERNAL, then RST_STREAM(NO_ERROR), without waiting for the request
//!   to end.
//! - A message over the size limit ends the call at once with
//!   RESOURCE_EXHAUSTED and RST_STREAM(NO_ERROR), even while the handler is
//!   still running.
//! - In a streaming call, a message that fails to decode is an INTERNAL
//!   error from the request stream; the call ends with the handler's
//!   status, then RST_STREAM(NO_ERROR).

use std::future::poll_fn;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Response, Status};

use crate::common::{self, script};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "vec", tag = "1")]
    body: Vec<u8>,
}

/// A body that is not valid protobuf: field 1 claims 127 bytes and has 1.
const BAD: &[u8] = &[0x0a, 0x7f, 0x01];

/// The start of a message whose prefix claims 8 MiB, over the 4 MiB default.
fn big_start() -> Bytes {
    let mut out = vec![0u8; 5 + 1024];
    out[1..5].copy_from_slice(&(8u32 << 20).to_be_bytes());
    Bytes::from(out)
}

struct Decode;

impl NamedService for Decode {
    const NAME: &'static str = "test.Decode";
}

impl Service for Decode {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(ProstCodec::<Msg, Msg>::default());
        match call.method() {
            "/test.Decode/Unary" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            // A handler that ends with the request stream's error, as most do.
            "/test.Decode/Stream" => {
                grpc.streaming(call, |req| async move {
                    let mut requests = req.into_inner();
                    while requests.message().await?.is_some() {}
                    Ok(Response::new(futures_util::stream::empty::<
                        Result<Msg, Status>,
                    >()))
                })
                .await
            }
            // A handler that ignores the request stream's error and runs on
            // for a second.
            "/test.Decode/Ignore" => {
                grpc.streaming(call, |req| async move {
                    let mut requests = req.into_inner();
                    let _ = requests.message().await;
                    rt::sleep(Duration::from_secs(1)).await;
                    Ok(Response::new(futures_util::stream::empty::<
                        Result<Msg, Status>,
                    >()))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// What a raw client saw of a call whose request it left open.
struct Seen {
    code: Option<Code>,
    /// When the status came, after the request went out.
    status_after: Duration,
    reset: Option<h2::Reason>,
}

/// Opens `method`, sends `first` and leaves the request open; waits up to
/// 3 s for the status, then up to 500 ms for a reset.
async fn send_open(addr: std::net::SocketAddr, method: &str, first: Bytes, end: bool) -> Seen {
    let h2 = common::connect(addr).await;
    let path = format!("/test.Decode/{method}");
    let (response, mut send) = script::open(&h2, common::request(&path, &[])).await;
    let start = rt::now();
    script::send_body(&mut send, first, end).await;
    let answer = rt::timeout(Duration::from_secs(3), common::read_answer(response)).await;
    let status_after = rt::now() - start;
    let code = answer.ok().map(|a| a.code());
    let reset = rt::timeout(
        Duration::from_millis(500),
        poll_fn(|cx| send.poll_reset(cx)),
    )
    .await
    .ok()
    .and_then(Result::ok);
    Seen {
        code,
        status_after,
        reset,
    }
}

async fn run(method: &str, first: Bytes) -> Seen {
    let server = common::start(Decode, Server::builder()).await;
    let seen = send_open(server.addr, method, first, false).await;
    server.shutdown().await;
    seen
}

#[test]
fn a_unary_request_that_fails_to_decode_ends_the_call_at_once() {
    rt::test(|| async {
        let seen = run("Unary", common::framed(BAD)).await;
        assert_eq!(seen.code, Some(Code::Internal), "the status");
        assert_eq!(
            seen.reset,
            Some(h2::Reason::NO_ERROR),
            "the client is stopped"
        );
    });
}

#[test]
fn a_unary_request_that_fails_to_decode_and_ends_is_internal() {
    rt::test(|| async {
        let server = common::start(Decode, Server::builder()).await;
        let seen = send_open(server.addr, "Unary", common::framed(BAD), true).await;
        assert_eq!(seen.code, Some(Code::Internal));
        server.shutdown().await;
    });
}

#[test]
fn a_streamed_request_that_fails_to_decode_ends_the_call() {
    rt::test(|| async {
        let seen = run("Stream", common::framed(BAD)).await;
        assert_eq!(seen.code, Some(Code::Internal));
        assert_eq!(seen.reset, Some(h2::Reason::NO_ERROR));
    });
}

#[test]
fn a_unary_request_over_the_limit_ends_the_call_at_once() {
    rt::test(|| async {
        let seen = run("Unary", big_start()).await;
        assert_eq!(seen.code, Some(Code::ResourceExhausted));
        assert_eq!(seen.reset, Some(h2::Reason::NO_ERROR));
    });
}

#[test]
fn a_streamed_request_over_the_limit_ends_the_call_under_the_handler() {
    rt::test(|| async {
        let seen = run("Ignore", big_start()).await;
        assert_eq!(seen.code, Some(Code::ResourceExhausted));
        assert!(
            seen.status_after < Duration::from_millis(500),
            "ended before the handler: after {:?}",
            seen.status_after
        );
        assert_eq!(seen.reset, Some(h2::Reason::NO_ERROR));
    });
}

#[test]
fn a_streamed_request_that_fails_to_decode_leaves_the_status_to_the_handler() {
    rt::test(|| async {
        let seen = run("Ignore", common::framed(BAD)).await;
        // The handler ignored the error and ended OK a second later.
        assert_eq!(seen.code, Some(Code::Ok));
        assert!(seen.status_after >= Duration::from_secs(1));
        assert_eq!(seen.reset, Some(h2::Reason::NO_ERROR));
    });
}
