//! The client's HTTP/2 connection against a server that writes raw frames:
//! keep-alive PINGs around a close, a close after the server ended the
//! connection, and a graceful GOAWAY that leaves a stream out.

use std::future::poll_fn;
use std::rc::Rc;
use std::time::Duration;

use http::Request;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::endpoint::Endpoint;
use super::http2::Http2;
use super::transport::{ClientTransport, Peer};
use crate::transport::in_process::{DuplexStream, InProcessListener, connect};
use crate::{Code, rt};

const SETTINGS: u8 = 0x4;
const HEADERS: u8 = 0x1;
const PING: u8 = 0x6;
const GOAWAY: u8 = 0x7;
const ACK: u8 = 0x1;

/// One frame: its type, flags, stream and payload.
fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    let mut out = vec![len[1], len[2], len[3], kind, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Reads the next frame's type, flags and payload; `None` at the end.
async fn read_frame(io: &mut DuplexStream) -> Option<(u8, u8, Vec<u8>)> {
    let mut head = [0; 9];
    io.read_exact(&mut head).await.ok()?;
    let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
    let mut payload = vec![0; len];
    io.read_exact(&mut payload).await.ok()?;
    Some((head[3], head[4], payload))
}

async fn write(io: &mut DuplexStream, bytes: &[u8]) {
    io.write_all(bytes).await.unwrap();
    io.flush().await.unwrap();
}

/// Takes the client's preface and answers with empty SETTINGS.
async fn preface(io: &mut DuplexStream) {
    let mut preface = [0; 24];
    io.read_exact(&mut preface).await.unwrap();
    assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    write(io, &frame(SETTINGS, 0, 0, &[])).await;
}

/// Serves the connection with `serve`, and hands back the client's side,
/// handshaken.
async fn connected<F, Fut>(serve: F) -> Rc<Http2>
where
    F: FnOnce(DuplexStream) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let listener = InProcessListener::new();
    let client = connect(listener.id()).unwrap();
    let server = listener.accept().await.unwrap();
    rt::spawn(serve(server)).detach();
    let endpoint = Endpoint::from_static("http://localhost");
    Http2::handshake(client, &endpoint, Peer::default())
        .await
        .unwrap()
}

/// Answers every PING with its ACK until the client goes.
async fn answer_pings(mut io: DuplexStream) {
    preface(&mut io).await;
    while let Some((kind, flags, payload)) = read_frame(&mut io).await {
        if kind == PING && flags & ACK == 0 {
            write(&mut io, &frame(PING, ACK, 0, &payload)).await;
        }
    }
}

fn request() -> Request<()> {
    Request::builder()
        .method("POST")
        .uri("http://localhost/t.Svc/Echo")
        .header("content-type", "application/grpc")
        .body(())
        .unwrap()
}

/// A keep-alive PING asked for after the close goes nowhere: the close
/// let go of the PING handle.
#[test]
fn no_keepalive_ping_after_the_close() {
    rt::test(|| async {
        let http2 = connected(answer_pings).await;
        http2.close();
        assert!(!http2.send_ping(), "no PING handle is left");
        let status = http2.clone().open(request()).await.err().unwrap();
        assert_eq!(status.code(), Code::Cancelled);
        assert_eq!(status.message(), "the channel was closed");
    });
}

/// An ACK that comes while no one waits for it still frees the next
/// keep-alive PING.
#[test]
fn an_ack_nobody_waits_for_frees_the_next_ping() {
    rt::test(|| async {
        let http2 = connected(answer_pings).await;
        assert!(http2.send_ping());
        // No one polls for the PONG: the ACK finds no waker.
        let mut again = false;
        for _ in 0..10_000 {
            rt::sleep(Duration::from_millis(1)).await;
            if http2.send_ping() {
                again = true;
                break;
            }
        }
        assert!(again, "the first PING was never answered");
        rt::timeout(Duration::from_secs(10), poll_fn(|cx| http2.poll_pong(cx)))
            .await
            .expect("the second PING's ACK");
    });
}

/// Closing a connection the server already ended still fails new calls
/// with the close's status.
#[test]
fn closing_an_ended_connection_keeps_the_close_status() {
    rt::test(|| async {
        let http2 = connected(|mut io| async move {
            preface(&mut io).await;
            // The client's ACK of our SETTINGS: it has read them. Then the
            // server goes.
            while let Some((kind, flags, _)) = read_frame(&mut io).await {
                if kind == SETTINGS && flags & ACK != 0 {
                    break;
                }
            }
            drop(io);
        })
        .await;
        rt::timeout(Duration::from_secs(10), poll_fn(|cx| http2.poll_ended(cx)))
            .await
            .expect("the connection ends");
        assert!(http2.is_ended());
        http2.close();
        let status = http2.clone().open(request()).await.err().unwrap();
        assert_eq!(status.code(), Code::Cancelled);
        assert_eq!(status.message(), "the channel was closed");
    });
}

/// A graceful GOAWAY (NO_ERROR) whose last stream is below the call's
/// fails the call as unavailable and marks it refused: the server never
/// processed it, so it may be retried.
#[test]
fn a_graceful_goaway_that_leaves_a_call_out_refuses_it() {
    rt::test(|| async {
        let http2 = connected(|mut io| async move {
            preface(&mut io).await;
            while let Some((kind, _, _)) = read_frame(&mut io).await {
                if kind == HEADERS {
                    // Last stream 0, NO_ERROR: no stream was processed.
                    write(&mut io, &frame(GOAWAY, 0, 0, &[0; 8])).await;
                }
            }
        })
        .await;
        let mut call = match http2.clone().open(request()).await {
            Ok(call) => call,
            Err(status) => panic!("the call didn't open: {status:?}"),
        };
        let head = rt::timeout(
            Duration::from_secs(10),
            poll_fn(|cx| call.poll_head(cx, false)),
        )
        .await
        .expect("the GOAWAY ends the call");
        let status = head.err().unwrap();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert!(call.refused(), "{status:?}");
        assert_eq!(http2.goaway_code(), Some(0));
        assert!(http2.is_ended());
    });
}
