//! A connection draining after the server's GOAWAY keeps its open calls
//! until they finish, whatever becomes of the channel's next connection:
//! a reconnect that fails (the listener is gone) or one that succeeds.
//! As gRPC C++ and grpc-go (issue #146).

use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::{Script, Seen, path, script};
use crate::common::{HeldPort, Running, Trigger, start, start_on};

/// A server whose `Hold` calls wait for `gate`, then answer one message;
/// other calls answer at once.
async fn serving(seen: &Seen, gate: &Trigger) -> Running {
    start(service(seen, gate), Server::builder()).await
}

/// [`serving`], on `port`.
async fn serving_on(seen: &Seen, gate: &Trigger, port: &HeldPort) -> Running {
    start_on(
        port.listener().await,
        service(seen, gate),
        Server::builder(),
    )
}

/// Answers every call, holding `Hold` calls until `gate` fires.
fn service(seen: &Seen, gate: &Trigger) -> Script {
    let (seen, gate) = (seen.clone(), gate.clone());
    script(move |mut call: Call| {
        let guard = seen.start(&call);
        let gate = gate.clone();
        async move {
            if call.path() == path("Hold") {
                gate.wait().await;
            }
            call.responses.send_headers();
            let _ = call.responses.send_message(Bytes::from_static(b"ok")).await;
            guard.finish(Status::ok(""))
        }
    })
}

/// A unary call to `method`, to its end.
async fn unary(channel: &Channel, method: &str) -> Result<(), Status> {
    let stream = channel.call(&path(method), Request::new(()), 1024).await?;
    stream.send_message(Bytes::new()).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

/// `future`, or a panic after ten seconds: a hang fails the test.
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    rt::timeout(Duration::from_secs(10), future)
        .await
        .expect("still waiting after 10 s")
}

/// Waits up to five seconds for the server to have `n` calls running.
async fn running(seen: &Seen, n: usize) {
    for _ in 0..1000 {
        if seen.running.get() >= n {
            return;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
    panic!("{} calls running, want {n}", seen.running.get());
}

/// Call A holds; the server stops gracefully (GOAWAY, listener closed);
/// call B's reconnect is refused; then A's handler answers. A must end
/// OK, not with the draining connection closed under it.
#[test]
fn a_failed_reconnect_leaves_a_draining_connections_calls_running() {
    rt::test(|| async {
        let seen = Seen::default();
        let gate = Trigger::default();
        let server = serving(&seen, &gate).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let a = rt::spawn({
            let channel = channel.clone();
            async move { unary(&channel, "Hold").await }
        });
        running(&seen, 1).await;
        server.stop.fire();
        rt::sleep(Duration::from_millis(50)).await;
        let b = within(unary(&channel, "Now")).await.unwrap_err();
        assert_eq!(b.code(), Code::Unavailable, "{b:?}");
        gate.fire();
        within(a).await.unwrap().unwrap();
        server.serving.await.unwrap().unwrap();
    });
}

/// As above, but call B reconnects to a new server on the same address:
/// B ends OK on the new connection, and A on the draining one.
#[test]
fn a_successful_reconnect_leaves_a_draining_connections_calls_running() {
    rt::test(|| async {
        let seen = Seen::default();
        let gate = Trigger::default();
        // The port stays this test's while its server restarts there.
        let port = HeldPort::new().await;
        let server = serving_on(&seen, &gate, &port).await;
        let addr = server.addr;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let a = rt::spawn({
            let channel = channel.clone();
            async move { unary(&channel, "Hold").await }
        });
        running(&seen, 1).await;
        server.stop.fire();
        rt::sleep(Duration::from_millis(50)).await;
        // The new server answers at once.
        let stop = Trigger::default();
        let fresh = script(|mut call: Call| async move {
            call.responses.send_headers();
            let _ = call.responses.send_message(Bytes::from_static(b"ok")).await;
            Status::ok("")
        });
        let listener = port.listener().await;
        let next = rt::spawn(
            Server::builder()
                .add_service(fresh)
                .serve_with_listener(listener, stop.clone().wait()),
        );
        within(unary(&channel, "Now")).await.unwrap();
        gate.fire();
        within(a).await.unwrap().unwrap();
        server.serving.await.unwrap().unwrap();
        stop.fire();
        next.await.unwrap().unwrap();
    });
}
