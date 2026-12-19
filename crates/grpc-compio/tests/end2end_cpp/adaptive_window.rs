//! Adaptive HTTP/2 windows (`http2_adaptive_window`): windows start at
//! 64 KiB and grow with the connection's bandwidth-delay product, on the
//! server and the client. Runs on compio and under the deterministic
//! runtime.

mod common;

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Status, rt};

/// Reads every request message and ends the call with OK.
fn reads_all(seen: &Seen) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        async move {
            loop {
                match call.requests.next().await {
                    Ok(Some(_)) => {}
                    Ok(None) => return guard.finish(Status::ok("")),
                    Err(status) => return guard.finish(status),
                }
            }
        }
    })
}

/// How much a new stream may send at once: its window, as far as the
/// connection's allows.
async fn send_window(tx: &mut h2::SendStream<Bytes>) -> usize {
    tx.reserve_capacity(64 * 1024 * 1024);
    while tx.capacity() == 0 {
        poll_fn(|cx| tx.poll_capacity(cx)).await.unwrap().unwrap();
    }
    // Let any further capacity arrive.
    rt::sleep(Duration::from_millis(5)).await;
    tx.capacity()
}

/// Sends `total` bytes of 1 KiB messages on `tx` as fast as the windows
/// allow, then ends the stream.
async fn upload(tx: &mut h2::SendStream<Bytes>, total: usize) {
    let message = framed(&[7u8; 1024 - 5]);
    let mut sent = 0;
    while sent < total {
        tx.reserve_capacity(message.len());
        while tx.capacity() < message.len() {
            poll_fn(|cx| tx.poll_capacity(cx)).await.unwrap().unwrap();
        }
        tx.send_data(message.clone(), false).unwrap();
        sent += message.len();
    }
    tx.send_data(Bytes::new(), true).unwrap();
}

/// Makes one small call, so the server's SETTINGS are in force.
async fn settle(h2: &h2::client::SendRequest<Bytes>) {
    let (response, mut tx) = open(h2, request(&path("up"), &[])).await;
    tx.send_data(framed(b"hi"), true).unwrap();
    assert_eq!(read_answer(response).await.code(), Code::Ok);
}

#[test]
fn server_windows_start_small_and_grow() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(
            reads_all(&seen),
            Server::builder().http2_adaptive_window(true),
        )
        .await;
        // A long link: 20 ms each way, so the window limits the upload.
        let link = delaying_relay(server.addr, Duration::from_millis(20)).await;
        let h2 = connect(link).await;
        settle(&h2).await;
        let (response, mut tx) = open(&h2, request(&path("up"), &[])).await;
        // The settling call may hold a few bytes of the connection window.
        assert!(send_window(&mut tx).await <= 65_535);
        upload(&mut tx, 4 * 1024 * 1024).await;
        assert_eq!(read_answer(response).await.code(), Code::Ok);
        // A new stream gets the grown window.
        let (_response, mut tx) = open(&h2, request(&path("up"), &[])).await;
        let grown = send_window(&mut tx).await;
        assert!(grown > 4 * 65_535, "{grown}");
        tx.send_reset(h2::Reason::CANCEL);
        server.shutdown().await;
    });
}

#[test]
fn fixed_windows_stay_as_configured() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(
            reads_all(&seen),
            Server::builder().initial_stream_window_size(100_000),
        )
        .await;
        let link = delaying_relay(server.addr, Duration::from_millis(20)).await;
        let h2 = connect(link).await;
        settle(&h2).await;
        let (response, mut tx) = open(&h2, request(&path("up"), &[])).await;
        assert_eq!(send_window(&mut tx).await, 100_000);
        upload(&mut tx, 2 * 1024 * 1024).await;
        assert_eq!(read_answer(response).await.code(), Code::Ok);
        let (_response, mut tx) = open(&h2, request(&path("up"), &[])).await;
        assert_eq!(send_window(&mut tx).await, 100_000);
        tx.send_reset(h2::Reason::CANCEL);
        server.shutdown().await;
    });
}

#[test]
fn keepalive_and_bdp_pings_share_the_connection() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(
            reads_all(&seen),
            Server::builder()
                .http2_adaptive_window(true)
                .http2_keepalive_interval(Duration::from_millis(30))
                .http2_keepalive_timeout(Duration::from_secs(1)),
        )
        .await;
        let link = delaying_relay(server.addr, Duration::from_millis(5)).await;
        let h2 = connect(link).await;
        for _ in 0..3 {
            let (response, mut tx) = open(&h2, request(&path("up"), &[])).await;
            upload(&mut tx, 512 * 1024).await;
            assert_eq!(read_answer(response).await.code(), Code::Ok);
            // Idle a few keep-alive intervals: the pings keep being answered.
            rt::sleep(Duration::from_millis(100)).await;
        }
        server.shutdown().await;
    });
}

/// A TCP relay on a free local port that forwards every connection to
/// `target`, holding each direction's bytes back by `delay`: a long link,
/// for tests that need round trips to take time. Throughput is not
/// limited, only latency.
async fn delaying_relay(target: SocketAddr, delay: std::time::Duration) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let Ok(server) = rt::TcpStream::connect(target).await else {
                continue;
            };
            let (client_read, client_write) = tokio::io::split(client);
            let (server_read, server_write) = tokio::io::split(server);
            rt::spawn(delayed_pipe(client_read, server_write, delay)).detach();
            rt::spawn(delayed_pipe(server_read, client_write, delay)).detach();
        }
    })
    .detach();
    addr
}

/// Copies `from` to `to`, each chunk `delay` after it was read.
async fn delayed_pipe<R, W>(mut from: R, mut to: W, delay: std::time::Duration)
where
    R: tokio::io::AsyncRead + Unpin + 'static,
    W: tokio::io::AsyncWrite + Unpin + 'static,
{
    use std::collections::VecDeque;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    type Queue = Rc<RefCell<(VecDeque<(std::time::Instant, Option<Bytes>)>, Option<Waker>)>>;
    let queue: Queue = Rc::default();
    let writer = {
        let queue = queue.clone();
        rt::spawn(async move {
            loop {
                let (at, chunk) = poll_fn(|cx| {
                    let mut q = queue.borrow_mut();
                    match q.0.pop_front() {
                        Some(item) => Poll::Ready(item),
                        None => {
                            q.1 = Some(cx.waker().clone());
                            Poll::Pending
                        }
                    }
                })
                .await;
                rt::sleep_until(at).await;
                match chunk {
                    Some(chunk) => {
                        if to.write_all(&chunk).await.is_err() || to.flush().await.is_err() {
                            return;
                        }
                    }
                    None => {
                        let _ = to.shutdown().await;
                        return;
                    }
                }
            }
        })
    };
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = from.read(&mut buf).await.unwrap_or(0);
        let chunk = (n > 0).then(|| Bytes::copy_from_slice(&buf[..n]));
        let done = chunk.is_none();
        let mut q = queue.borrow_mut();
        q.0.push_back((rt::now() + delay, chunk));
        if let Some(w) = q.1.take() {
            w.wake();
        }
        drop(q);
        if done {
            break;
        }
    }
    let _ = writer.await;
}
