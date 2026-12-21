//! A call waiting for a stream (its connection is full, and another is
//! being dialed) ends CANCELLED when the channel is closed under it.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::path;

/// What the server saw: TCP connections accepted, and calls held.
#[derive(Default)]
struct Seen {
    connections: Cell<u32>,
    held: Cell<u32>,
}

/// A server whose first connection allows one stream at a time and holds
/// every call it gets; it accepts later TCP connections but never answers
/// their HTTP/2 handshake, so their dials never finish.
async fn one_stream_server(seen: Rc<Seen>) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        let mut silent = Vec::new();
        while let Ok((io, _)) = listener.accept().await {
            seen.connections.set(seen.connections.get() + 1);
            if seen.connections.get() > 1 {
                silent.push(io);
                continue;
            }
            let seen = seen.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::Builder::new()
                    .max_concurrent_streams(1)
                    .handshake::<_, Bytes>(io)
                    .await
                else {
                    return;
                };
                let mut held = Vec::new();
                while let Some(Ok((_request, respond))) = conn.accept().await {
                    seen.held.set(seen.held.get() + 1);
                    held.push(respond);
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// Opens a call and waits for its response headers.
async fn call(channel: Channel) -> Result<(), Status> {
    let stream = channel.call(&path("Held"), Request::new(()), 1024).await?;
    stream.close_send();
    stream.headers().await.map(drop)
}

/// Waits (bounded) for `ready`.
async fn until(what: &str, ready: impl Fn() -> bool) {
    let give_up = rt::now() + Duration::from_secs(10);
    while !ready() {
        assert!(rt::now() < give_up, "timed out waiting for {what}");
        rt::sleep(Duration::from_millis(5)).await;
    }
}

/// The second call finds the only connection full and waits while the
/// channel dials another; closing the channel ends it CANCELLED.
#[test]
fn closing_the_channel_cancels_a_call_waiting_for_a_stream() {
    rt::test(|| async {
        let seen = Rc::new(Seen::default());
        let addr = one_stream_server(seen.clone()).await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .max_connections_per_address(2)
            .connect_lazy();
        let first = rt::spawn(call(channel.clone()));
        until("the first call to be held", || seen.held.get() == 1).await;
        let second = rt::spawn(call(channel.clone()));
        // The second call asked for another connection, whose dial hangs.
        until("the second connection", || seen.connections.get() == 2).await;
        channel.close();
        let err = second.await.unwrap().expect_err("the waiting call ends");
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        assert_eq!(err.message(), "the channel was closed", "{err:?}");
        let err = first.await.unwrap().expect_err("the held call ends too");
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        assert_eq!(seen.held.get(), 1, "the second call never reached it");
    });
}
