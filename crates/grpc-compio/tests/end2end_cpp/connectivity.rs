//! gRPC C++'s core end-to-end scenario for a channel's connectivity state
//! (grpc/test/core/end2end/tests/connectivity.cc), with grpc-compio's
//! `Channel::state` and `Channel::wait_for_state_change`. Runs on compio and
//! under the deterministic runtime.

use crate::common;

use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::client::{Channel, ConnectivityState, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Status};

use ConnectivityState::*;

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

/// A port nothing listens on yet.
async fn free_addr() -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    listener.local_addr().unwrap()
}

/// Serves `e2e.Core` at `addr`, answering every call UNIMPLEMENTED.
async fn serve_at(addr: SocketAddr) -> Running {
    let listener = Listener::bind(addr, ListenerOptions::new()).await.unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder();
    let router = server.add_service(script(|_call| async { Status::unimplemented("xyz") }));
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

/// `f`'s output, or `None` once `timeout` passes.
async fn within<T>(timeout: Duration, f: impl Future<Output = T>) -> Option<T> {
    let mut f = pin!(f);
    let mut timer = pin!(rt::sleep(timeout));
    poll_fn(|cx| {
        if let Poll::Ready(out) = f.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        timer.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// Follows the channel's state until it is `want`; the states seen on the
/// way, `want` last. Fails after 10 s.
async fn until_state(channel: &Channel, want: ConnectivityState) -> Vec<ConnectivityState> {
    let mut seen = vec![channel.state(false)];
    let deadline = rt::now() + Duration::from_secs(10);
    while *seen.last().unwrap() != want {
        let left = deadline.saturating_duration_since(rt::now());
        let from = *seen.last().unwrap();
        match within(left, channel.wait_for_state_change(from)).await {
            Some(state) => seen.push(state),
            None => panic!("never {want}: saw {seen:?}"),
        }
    }
    seen
}

// connectivity.cc: the channel starts idle and stays idle while nobody
// asks it to connect; a watch on it runs out with no change.
#[test]
fn cpp_connectivity_idle_until_asked() {
    rt::test(|| async {
        let addr = free_addr().await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        assert_eq!(channel.state(false), Idle);
        let change = within(
            Duration::from_millis(300),
            channel.wait_for_state_change(Idle),
        )
        .await;
        assert_eq!(change, None, "nothing asked it to connect");
        assert_eq!(channel.state(false), Idle);
    });
}

// connectivity.cc: asked to connect with no server, the channel goes
// through connecting to transient failure, and keeps retrying without
// getting ready; once a server listens it becomes ready; when the server
// goes away it leaves ready and idles.
#[test]
fn cpp_connectivity_follows_the_server() {
    rt::test(|| async {
        let addr = free_addr().await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        assert_eq!(channel.state(true), Idle);
        let seen = until_state(&channel, TransientFailure).await;
        assert_eq!(seen.first(), Some(&Idle));
        assert!(!seen.contains(&Ready), "{seen:?}");
        // Retries go on in the background and fail again.
        rt::sleep(Duration::from_secs(1)).await;
        assert_ne!(channel.state(false), Ready);

        let server = serve_at(addr).await;
        let seen = until_state(&channel, Ready).await;
        assert!(!seen.contains(&Idle), "reconnects on its own: {seen:?}");
        let client = Client::new(channel.clone());
        let err = client
            .unary(
                Request::new(Empty {}),
                &path("foo"),
                ProstCodec::<Empty, Empty>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::Unimplemented,
            "the call reached the server: {err:?}"
        );

        server.shutdown().await;
        // Waiting for the server to stop lets the channel see the loss.
        until_state(&channel, Idle).await;
        // Idle stays idle until asked again; asked, it fails to connect.
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(channel.state(false), Idle);
        channel.state(true);
        until_state(&channel, TransientFailure).await;
    });
}

// connectivity.cc: several watchers of one channel all see its change.
#[test]
fn cpp_connectivity_every_watcher_sees_the_change() {
    rt::test(|| async {
        let server = serve_at(free_addr().await).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let watchers: Vec<_> = (0..3)
            .map(|_| {
                let channel = channel.clone();
                rt::spawn(async move { channel.wait_for_state_change(Idle).await })
            })
            .collect();
        rt::sleep(Duration::from_millis(10)).await;
        channel.state(true);
        for watcher in watchers {
            let state = watcher.await.unwrap();
            assert!(matches!(state, Connecting | Ready), "{state:?}");
        }
        until_state(&channel, Ready).await;
        channel.close();
        assert_eq!(channel.state(false), Idle);
        server.shutdown().await;
    });
}
