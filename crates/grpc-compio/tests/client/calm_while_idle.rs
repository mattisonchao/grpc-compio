//! gRFC A8: a GOAWAY with ENHANCE_YOUR_CALM ("too many pings") on a
//! connection that has no call open. The subchannel sees it on its own,
//! with no call to report it, takes the connection down and dials again,
//! and the next call goes through on the new connection.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::{Request, Status, rt};

use crate::common::script::path;

/// What the server did: connections accepted, and GOAWAYs sent.
#[derive(Default)]
struct Seen {
    connections: Cell<u32>,
    calmed: Cell<u32>,
}

/// An h2 server that answers each call OK. On its first connection, once
/// the first call has been answered and the connection is idle, it sends
/// GOAWAY with ENHANCE_YOUR_CALM and closes it.
async fn calm_after_first_call(seen: Rc<Seen>) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            seen.connections.set(seen.connections.get() + 1);
            let calming = seen.connections.get() == 1;
            let seen = seen.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                // Set once the first call is answered: the GOAWAY goes out
                // a moment later, while the connection keeps being driven
                // (so the answer is flushed and the call has ended first).
                let mut calm_at: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>> =
                    None;
                loop {
                    let next = std::future::poll_fn(|cx| {
                        if let Some(timer) = &mut calm_at
                            && timer.as_mut().poll(cx).is_ready()
                        {
                            return std::task::Poll::Ready(None);
                        }
                        conn.poll_accept(cx).map(Some)
                    })
                    .await;
                    match next {
                        None => {
                            calm_at = None;
                            seen.calmed.set(seen.calmed.get() + 1);
                            conn.abrupt_shutdown(h2::Reason::ENHANCE_YOUR_CALM);
                        }
                        Some(Some(Ok((request, respond)))) => {
                            answer(request, respond).await;
                            if calming && seen.calmed.get() == 0 && calm_at.is_none() {
                                let at = rt::now() + Duration::from_millis(50);
                                calm_at = Some(Box::pin(rt::sleep_until(at)));
                            }
                        }
                        Some(_) => break,
                    }
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// Answers a call with no message and OK, once its request has ended.
async fn answer(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
) {
    let mut body = request.into_body();
    while let Some(Ok(chunk)) = body.data().await {
        let _ = body.flow_control().release_capacity(chunk.len());
    }
    let response = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let Ok(mut send) = respond.send_response(response, false) else {
        return;
    };
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    let _ = send.send_trailers(trailers);
}

/// One call, to its end.
async fn call(channel: &Channel) -> Result<(), Status> {
    let mut request = Request::new(());
    request.set_wait_for_ready(true);
    request.set_timeout(Duration::from_secs(5));
    let stream = channel.call(&path("Calm"), request, 1024).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

/// The GOAWAY comes while no call is open: the subchannel notices it by
/// itself, and the next call goes through on a new connection.
#[test]
fn too_many_pings_on_an_idle_connection_makes_the_channel_dial_again() {
    rt::test(|| async {
        let seen = Rc::new(Seen::default());
        let addr = calm_after_first_call(seen.clone()).await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        call(&channel).await.expect("the first call goes through");
        // Wait (bounded) for the server to have sent its GOAWAY.
        let give_up = rt::now() + Duration::from_secs(5);
        while seen.calmed.get() == 0 && rt::now() < give_up {
            rt::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(seen.calmed.get(), 1, "the server sent its GOAWAY");
        // A call made while the subchannel is still taking the old
        // connection down can fail UNAVAILABLE; one soon goes through.
        let give_up = rt::now() + Duration::from_secs(5);
        let mut last = None;
        while rt::now() < give_up {
            match call(&channel).await {
                Ok(()) => {
                    last = None;
                    break;
                }
                Err(status) => last = Some(status),
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(last.is_none(), "a call after the GOAWAY: {last:?}");
        assert_eq!(seen.connections.get(), 2, "it went on a new connection");
        channel.close();
    });
}
