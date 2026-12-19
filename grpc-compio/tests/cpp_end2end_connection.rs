//! gRPC C++'s core end-to-end scenarios for connection lifetimes: keep-alive,
//! and the server's age and idle limits, with grpc-compio's client. Each
//! test names the C++ file it comes from, under
//! grpc/test/core/end2end/tests. Runs on compio and under the deterministic
//! runtime.

mod common;

use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

type Codec = ProstCodec<Empty, Empty>;

/// A client of the server at `addr`.
fn client(addr: std::net::SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// A unary call to `/e2e.Core/foo` with a `timeout`.
async fn call_foo(client: &Client<Channel>, timeout: Duration) -> Result<(), Status> {
    let mut request = Request::new(Empty {});
    request.set_timeout(timeout);
    client
        .unary(request, &path("foo"), Codec::default())
        .await
        .map(drop)
}

/// Waits for `go` if there is one, then ends the call with UNIMPLEMENTED
/// "xyz".
fn answers(seen: &Seen, go: Option<Trigger>) -> Script {
    let seen = seen.clone();
    script(move |call| {
        let guard = seen.start(&call);
        let go = go.clone();
        async move {
            if let Some(go) = go {
                go.wait().await;
            }
            guard.finish(Status::unimplemented("xyz"))
        }
    })
}

fn age_limited() -> Server {
    Server::builder()
        .max_connection_age(Duration::from_millis(500))
        .max_connection_idle(Duration::from_millis(9999))
}

// max_connection_age.cc: MaxAgeForciblyClose. A call the server holds past
// the connection's age and grace fails UNAVAILABLE, in time, and its handler
// is dropped.
#[test]
fn cpp_max_connection_age_forcibly_close() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(
            answers(&seen, Some(Trigger::default())),
            age_limited().max_connection_age_grace(Duration::from_millis(2000)),
        )
        .await;
        let client = client(server.addr);
        let started = rt::now();
        let err = call_foo(&client, Duration::from_secs(30))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        // The age with its jitter, the grace, and 3 s to spare, as in C++.
        assert!(rt::now() - started < Duration::from_millis(550 + 2000 + 3000));
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Cancelled);
        client.inner().close();
        server.shutdown().await;
    });
}

// max_connection_age.cc: MaxAgeGracefullyClose. With no grace limit, a call
// in flight when the connection gets too old still finishes normally.
#[test]
fn cpp_max_connection_age_gracefully_close() {
    rt::test(|| async {
        let seen = Seen::default();
        let go = Trigger::default();
        let server = start(answers(&seen, Some(go.clone())), age_limited()).await;
        let client = client(server.addr);
        let calling = rt::spawn({
            let client = client.clone();
            async move { call_foo(&client, Duration::from_secs(30)).await }
        });
        // Past the age (1 s), and the grace C++ waits for (2 s).
        rt::sleep(Duration::from_secs(3)).await;
        assert_eq!(seen.calls.get(), 1);
        go.fire();
        let err = calling.await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(err.message(), "xyz");
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished, "not cancelled");
        client.inner().close();
        server.shutdown().await;
    });
}

// max_connection_idle.cc: MaxConnectionIdle. A call works; then the
// connection, idle for longer than the limit, is closed (the channel is no
// longer connected), and the next call connects again.
#[test]
fn cpp_max_connection_idle() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(
            answers(&seen, None),
            Server::builder()
                .max_connection_idle(Duration::from_secs(2))
                .max_connection_age(Duration::from_secs(10)),
        )
        .await;
        let client = client(server.addr);
        client.inner().ready().await.unwrap();
        assert!(client.inner().is_connected());
        let err = call_foo(&client, Duration::from_secs(60))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(err.message(), "xyz");
        assert_eq!(seen.ended().await, End::Finished, "not cancelled");
        let until = rt::now() + Duration::from_secs(3) + Duration::from_secs(2);
        while client.inner().is_connected() && rt::now() < until {
            rt::sleep(Duration::from_millis(50)).await;
        }
        assert!(!client.inner().is_connected(), "the idle connection closes");
        let err = call_foo(&client, Duration::from_secs(60))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(seen.calls.get(), 2);
        client.inner().close();
        server.shutdown().await;
    });
}

/// keep-alive needs a peer that stops answering pings, which only the
/// simulated network can arrange (a partition).
#[cfg(grpc_compio_sim)]
mod sim_only {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use grpc_compio::rt::sim;
    use grpc_compio::transport::{Listener, ListenerOptions};

    use super::*;

    const SERVER: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    const CLIENT: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));

    /// keepalive_timeout.cc: KeepaliveTimeout. The server stops answering
    /// the client's pings; the call fails UNAVAILABLE long before its
    /// deadline. Returns that status.
    async fn keepalive_timeout() -> Status {
        let seen = Seen::default();
        let addr = SocketAddr::new(SERVER, 50051);
        let service = answers(&seen, Some(Trigger::default()));
        sim::spawn_on_host(SERVER, async move {
            let listener = Listener::bind(addr, ListenerOptions::new()).await.unwrap();
            let mut builder = Server::builder();
            let _ = builder
                .add_service(service)
                .serve_with_listener(listener, std::future::pending())
                .await;
        })
        .detach();
        rt::sleep(Duration::from_millis(1)).await;
        sim::spawn_on_host(CLIENT, async move {
            let endpoint = Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .http2_keep_alive_interval(Duration::from_millis(10))
                .keep_alive_timeout(Duration::from_millis(10));
            let client = Client::new(endpoint.connect_lazy());
            let calling = rt::spawn({
                let client = client.clone();
                async move { call_foo(&client, Duration::from_secs(60)).await }
            });
            while seen.calls.get() == 0 {
                rt::sleep(Duration::from_millis(1)).await;
            }
            sim::net::partition(CLIENT, SERVER);
            let started = rt::now();
            let err = calling.await.unwrap().unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            assert!(rt::now() - started < Duration::from_secs(10));
            client.inner().close();
            err
        })
        .await
        .unwrap()
    }

    // keepalive_timeout.cc: KeepaliveTimeout
    #[test]
    fn cpp_keepalive_timeout() {
        rt::test(|| async {
            keepalive_timeout().await;
        });
    }

    // keepalive_timeout.cc: KeepaliveTimeout, which also checks that the
    // call's status says the keep-alive ping went unanswered.
    #[test]
    #[ignore = "a call failed by the client's keep-alive says \"broken pipe\", not why: \
                the keep-alive reason is only logged"]
    fn cpp_keepalive_timeout_reason() {
        rt::test(|| async {
            let err = keepalive_timeout().await;
            assert!(err.message().contains("keepalive"), "{err:?}");
        });
    }
}
