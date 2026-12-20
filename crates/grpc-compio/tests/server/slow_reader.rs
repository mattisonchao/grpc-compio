//! A client-streaming call whose client sends many small messages back to
//! back, one DATA frame each, while its handler reads slowly or not yet:
//! h2 must not take the burst for abuse and close the connection (#152),
//! and flow control still holds the client back. Raw h2 client; on compio
//! and on compio-sim.

use crate::common;

use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::{Server, Service};
use grpc_compio::{Code, Status};

/// The smallest windows HTTP/2 allows by default: h2's own budget for
/// small DATA frames is smallest with them (32,767 bytes).
const SMALL_WINDOW: u32 = 65_535;

/// Reads every request message, sleeping `pause` after each; answers OK
/// with the count in `x-count`.
fn reader(pause: Duration) -> Script {
    script(move |mut call| async move {
        let mut read = 0;
        loop {
            match call.requests.message().await {
                Ok(Some(_)) => {
                    read += 1;
                    if !pause.is_zero() {
                        rt::sleep(pause).await;
                    }
                }
                Ok(None) => break,
                Err(status) => return status,
            }
        }
        let mut md = grpc_compio::metadata::MetadataMap::new();
        md.insert("x-count", read.to_string().parse().unwrap());
        Status::with_metadata(Code::Ok, "", md)
    })
}

/// Sends `count` request messages of `len` bytes, one DATA frame each,
/// back to back, then ends the request; reads the answer.
async fn many_small_frames(
    h2: &h2::client::SendRequest<Bytes>,
    count: usize,
    len: usize,
) -> Answer {
    let (response, mut tx) = open(h2, request(&path("stream"), &[])).await;
    let message = framed(&vec![7u8; len]);
    for _ in 0..count {
        tx.send_data(message.clone(), false).unwrap();
    }
    tx.send_data(Bytes::new(), true).unwrap();
    read_answer(response).await
}

/// The issue's shape: one call first, then 200 messages of 30 bytes back
/// to back and the end of the request, then one more call on the same
/// connection. Every call ends OK, with every message read.
async fn burst(handler: Script, server: Server) {
    let server = start(handler, server).await;
    let h2 = connect(server.addr).await;
    let a = many_small_frames(&h2, 1, 30).await;
    assert_eq!(a.code(), Code::Ok, "{:?}", a.status());
    let a = many_small_frames(&h2, 200, 30).await;
    assert_eq!(a.code(), Code::Ok, "{:?}", a.status());
    assert_eq!(a.grpc().get("x-count").unwrap(), "200");
    let a = many_small_frames(&h2, 1, 30).await;
    assert_eq!(
        a.code(),
        Code::Ok,
        "the connection still serves: {:?}",
        a.status()
    );
    drop(h2);
    server.shutdown().await;
}

fn small_windows() -> Server {
    Server::builder()
        .initial_stream_window_size(SMALL_WINDOW)
        .initial_connection_window_size(SMALL_WINDOW)
}

/// The report: small windows, a handler that sleeps 10 ms per message.
#[test]
fn a_burst_of_small_messages_to_a_slow_reader_keeps_the_connection() {
    rt::test(|| async { burst(reader(Duration::from_millis(10)), small_windows()).await });
}

/// The burst alone does it: h2 takes in every frame already read before
/// any call runs, so even a handler that reads at once is no help.
#[test]
fn a_burst_of_small_messages_to_a_fast_reader_keeps_the_connection() {
    rt::test(|| async { burst(reader(Duration::ZERO), small_windows()).await });
}

/// A handler that awaits other work before it reads anything.
#[test]
fn a_burst_of_small_messages_to_a_busy_handler_keeps_the_connection() {
    rt::test(|| async {
        let read = reader(Duration::ZERO);
        let busy = script(move |call| {
            let read = read.clone();
            async move {
                rt::sleep(Duration::from_millis(500)).await;
                read.call(call).await
            }
        });
        burst(busy, small_windows()).await
    });
}

/// The default windows too.
#[test]
fn a_burst_of_small_messages_keeps_the_connection_with_the_default_windows() {
    rt::test(|| async { burst(reader(Duration::from_millis(10)), Server::builder()).await });
}

/// Backpressure still holds: a handler that has not read yet leaves its
/// stream window closed, so a client sending a large message stalls once
/// it has sent one window's worth, and the server buffers no more than
/// that. Once the handler reads, the rest goes through.
#[test]
fn a_handler_that_does_not_read_holds_the_client_to_its_window() {
    rt::test(|| async {
        const WINDOW: usize = SMALL_WINDOW as usize;
        const LEN: usize = 1024 * 1024;
        let go = Trigger::default();
        let script = {
            let go = go.clone();
            script(move |mut call| {
                let go = go.clone();
                async move {
                    go.wait().await;
                    let message = call.requests.message().await;
                    match message {
                        Ok(Some(m)) if m.len() == LEN => Status::ok(""),
                        other => Status::internal(format!("{other:?}")),
                    }
                }
            })
        };
        let server = start(
            script,
            Server::builder().initial_stream_window_size(WINDOW as u32),
        )
        .await;
        let h2 = connect(server.addr).await;
        let (response, mut tx) = open(&h2, request(&path("big"), &[])).await;
        let mut body = framed(&vec![3u8; LEN]);
        tx.reserve_capacity(body.len());
        // Sends what the window allows until it stays shut for a while.
        let mut sent = 0;
        loop {
            let granted = rt::timeout(
                Duration::from_millis(300),
                std::future::poll_fn(|cx| tx.poll_capacity(cx)),
            )
            .await;
            let Ok(Some(Ok(n))) = granted else { break };
            let piece = body.split_to(n.min(body.len()));
            sent += piece.len();
            tx.send_data(piece, false).unwrap();
        }
        assert!(sent <= WINDOW, "sent {sent} past the {WINDOW}-byte window");
        assert!(!body.is_empty(), "the window held the message back");
        // The handler reads: the window opens for the rest.
        go.fire();
        while !body.is_empty() {
            let n = std::future::poll_fn(|cx| tx.poll_capacity(cx))
                .await
                .unwrap()
                .unwrap();
            let piece = body.split_to(n.min(body.len()));
            tx.send_data(piece, false).unwrap();
        }
        tx.send_data(Bytes::new(), true).unwrap();
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::Ok, "{:?}", a.status());
        drop(h2);
        server.shutdown().await;
    });
}
