//! Client-side health checking (gRFC A17) end to end: a balanced channel
//! whose endpoint names a health service watches it on each connection, and
//! sends calls only to backends that answer `SERVING`.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::server::{Call, NamedService, Server, Service};
use grpc_compio::{Code, ConnectivityState, Request, Status, rt};

use crate::common::script::{Seen, forever};
use crate::common::{Running, start};

const WATCH: &str = "/grpc.health.v1.Health/Watch";
const CHECK: &str = "/grpc.health.v1.Health/Check";

type Handler = dyn Fn(Call) -> Pin<Box<dyn Future<Output = Status>>>;

/// A `grpc.health.v1.Health` service scripted by each test.
#[derive(Clone)]
struct Health(Rc<Handler>);

impl NamedService for Health {
    const NAME: &'static str = "grpc.health.v1.Health";
}

impl Service for Health {
    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
        (self.0)(call)
    }
}

/// How the server's Watch handler answers.
#[derive(Clone, Copy)]
enum Watch {
    /// Sends this `HealthCheckResponse` body, then holds the stream.
    Answer(&'static [u8]),
    /// Ends the stream with this code, sending nothing.
    End(Code),
}

/// A server whose Watch answers as `watch` says, recording the request it
/// read in `seen`; `Check` answers OK.
async fn backend(watch: Watch, seen: &Seen) -> Running {
    let seen = seen.clone();
    let service = Health(Rc::new(move |mut call: Call| {
        let seen = seen.clone();
        Box::pin(async move {
            if call.path() != WATCH {
                let _ = call.requests.message().await;
                call.responses.send_headers();
                let _ = call.responses.send_message(Bytes::from_static(b"")).await;
                return Status::new(Code::Ok, "");
            }
            if let Ok(Some(request)) = call.requests.message().await {
                seen.push(request);
            }
            match watch {
                Watch::Answer(body) => {
                    call.responses.send_headers();
                    let _ = call.responses.send_message(Bytes::from_static(body)).await;
                    forever().await;
                    Status::internal("unreachable")
                }
                Watch::End(code) => Status::new(code, "ended by the test"),
            }
        })
    }));
    start(service, Server::builder()).await
}

/// A round_robin channel to `server` that checks the health of `svc`.
fn checked(server: &Running) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
        .unwrap()
        .health_check_service("svc");
    Channel::balance_list([endpoint])
}

/// Waits up to a few seconds for `channel` to reach `want`.
async fn reach(channel: &Channel, want: ConnectivityState) {
    for _ in 0..500 {
        if channel.state(true) == want {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the channel is {:?}, want {want:?}", channel.state(false));
}

/// One `Check` call; its status.
async fn check(channel: &Channel) -> Result<(), Status> {
    let stream = channel
        .call(CHECK, Request::new(()), 4 * 1024 * 1024)
        .await?;
    stream.send_message(Bytes::new()).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

/// A backend that answers SERVING takes calls, and the Watch it got names
/// the configured service.
#[test]
fn a_serving_backend_takes_calls() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = backend(Watch::Answer(&[0x08, 0x01]), &seen).await;
        let channel = checked(&server);
        reach(&channel, ConnectivityState::Ready).await;
        check(&channel).await.unwrap();
        // `HealthCheckRequest { service: "svc" }`.
        assert_eq!(seen.messages(), [Bytes::from_static(b"\x0a\x03svc")]);
        // Closing the channel closes the connection, and stops the watch.
        channel.close();
        let mut idle = false;
        for _ in 0..500 {
            if channel.state(false) == ConnectivityState::Idle {
                idle = true;
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(idle, "{:?}", channel.state(false));
        channel.shutdown();
        server.shutdown().await;
    });
}

/// The server stops gracefully (GOAWAY) while the health watch runs: the
/// subchannel leaves READY at once (#205), so the watch is stopped and its
/// stream reset, and the server, which waits for its calls, can finish
/// (#185).
#[test]
fn a_graceful_stop_ends_the_health_watch() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = backend(Watch::Answer(&[0x08, 0x01]), &seen).await;
        let channel = checked(&server);
        reach(&channel, ConnectivityState::Ready).await;
        let stop = server.stop.clone();
        let serving = server.serving;
        stop.fire();
        rt::timeout(Duration::from_secs(5), serving)
            .await
            .expect("the server still waits for the health watch")
            .unwrap()
            .unwrap();
        assert_ne!(channel.state(false), ConnectivityState::Ready);
        channel.shutdown();
    });
}

/// A server without the health service (Watch is UNIMPLEMENTED) counts as
/// healthy.
#[test]
fn a_server_without_health_checking_counts_as_healthy() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = backend(Watch::End(Code::Unimplemented), &seen).await;
        let channel = checked(&server);
        reach(&channel, ConnectivityState::Ready).await;
        check(&channel).await.unwrap();
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A backend whose health stream ends unanswered, says NOT_SERVING, or
/// sends an answer that doesn't decode, fails: its calls fail UNAVAILABLE
/// with the reason.
#[test]
fn an_unhealthy_backend_fails_calls() {
    let cases: [(Watch, &str); 3] = [
        (
            Watch::End(Code::Ok),
            "health check of \"svc\" failed: the health stream ended",
        ),
        (
            Watch::Answer(&[0x08, 0x02]),
            "health check of \"svc\": NOT_SERVING",
        ),
        (
            // Field 1 with wire type 7, which protobuf doesn't have.
            Watch::Answer(&[0x0f]),
            "health check of \"svc\" failed: bad health answer: unknown wire type",
        ),
    ];
    rt::test(move || async move {
        for (watch, want) in cases {
            let seen = Seen::default();
            let server = backend(watch, &seen).await;
            let channel = checked(&server);
            reach(&channel, ConnectivityState::TransientFailure).await;
            let status = check(&channel).await.unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status:?}");
            assert!(status.message().contains(want), "{want}: {status:?}");
            channel.shutdown();
            server.shutdown().await;
        }
    });
}
