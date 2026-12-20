//! A TCP relay that records the HTTP/2 frames each side of one connection
//! sends, and helpers to read DATA frames and gRPC messages from them: for
//! tests of what goes on the wire. Needs tokio's `io-util`.
#![allow(dead_code)]

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::rt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The bytes each side sent through the relay.
#[derive(Default)]
pub struct Wire {
    pub from_client: Vec<u8>,
    pub from_server: Vec<u8>,
}

/// Relays one connection to `server`, recording both ways.
pub async fn relay(server: SocketAddr) -> (SocketAddr, Rc<RefCell<Wire>>) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let wire = Rc::new(RefCell::new(Wire::default()));
    let log = wire.clone();
    rt::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let server = rt::TcpStream::connect(server).await.unwrap();
        let (client_read, client_write) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        let up = pump(client_read, server_write, log.clone(), true);
        let down = pump(server_read, client_write, log, false);
        rt::spawn(up).detach();
        down.await;
    })
    .detach();
    (addr, wire)
}

/// Copies `from` to `to` until either ends, logging what passes.
async fn pump(
    mut from: impl tokio::io::AsyncRead + Unpin,
    mut to: impl tokio::io::AsyncWrite + Unpin,
    log: Rc<RefCell<Wire>>,
    from_client: bool,
) {
    let mut buf = vec![0; 16 * 1024];
    loop {
        let n = match from.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        {
            let mut wire = log.borrow_mut();
            let side = if from_client {
                &mut wire.from_client
            } else {
                &mut wire.from_server
            };
            side.extend_from_slice(&buf[..n]);
        }
        if to.write_all(&buf[..n]).await.is_err() || to.flush().await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}

/// An HTTP/2 DATA frame.
#[derive(Debug)]
pub struct Data {
    pub stream: u32,
    pub end_stream: bool,
    pub payload: Vec<u8>,
}

/// The DATA frames in `bytes`, after the client's preface if `from_client`.
pub fn data_frames(bytes: &[u8], from_client: bool) -> Vec<Data> {
    const PREFACE: usize = 24;
    let mut rest = if from_client {
        &bytes[PREFACE..]
    } else {
        bytes
    };
    let mut frames = Vec::new();
    while rest.len() >= 9 {
        let len = usize::from(rest[0]) << 16 | usize::from(rest[1]) << 8 | usize::from(rest[2]);
        let (kind, flags) = (rest[3], rest[4]);
        let stream = u32::from_be_bytes([rest[5], rest[6], rest[7], rest[8]]) & 0x7fff_ffff;
        if rest.len() < 9 + len {
            break;
        }
        let payload = &rest[9..9 + len];
        if kind == 0 {
            // No padding: neither side pads.
            assert_eq!(flags & 0x8, 0, "a padded DATA frame");
            frames.push(Data {
                stream,
                end_stream: flags & 0x1 != 0,
                payload: payload.to_vec(),
            });
        }
        rest = &rest[9 + len..];
    }
    frames
}

/// The compressed flag of each gRPC message in `frames`, in order.
pub fn compressed_flags(frames: &[Data]) -> Vec<bool> {
    let body: Vec<u8> = frames.iter().flat_map(|f| f.payload.clone()).collect();
    let mut rest = &body[..];
    let mut flags = Vec::new();
    while rest.len() >= 5 {
        let len = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
        flags.push(rest[0] == 1);
        rest = &rest[5 + len..];
    }
    assert!(rest.is_empty(), "a partial message");
    flags
}

/// The request's DATA frames, from a connection that carried one call.
pub fn request_frames(wire: &RefCell<Wire>) -> Vec<Data> {
    let frames = data_frames(&wire.borrow().from_client, true);
    let stream = frames.first().expect("a request DATA frame").stream;
    assert!(frames.iter().all(|f| f.stream == stream), "{frames:?}");
    frames
}

/// The response's DATA frames, from a connection that carried one call.
pub fn response_frames(wire: &RefCell<Wire>) -> Vec<Data> {
    data_frames(&wire.borrow().from_server, false)
}

/// How many PINGs (not ACKs) are in `bytes`, after the client's preface
/// if `from_client`.
pub fn pings(bytes: &[u8], from_client: bool) -> usize {
    const PREFACE: usize = 24;
    let mut rest = if from_client {
        &bytes[PREFACE.min(bytes.len())..]
    } else {
        bytes
    };
    let mut pings = 0;
    while rest.len() >= 9 {
        let len = usize::from(rest[0]) << 16 | usize::from(rest[1]) << 8 | usize::from(rest[2]);
        let (kind, flags) = (rest[3], rest[4]);
        if rest.len() < 9 + len {
            break;
        }
        if kind == 0x6 && flags & 0x1 == 0 {
            pings += 1;
        }
        rest = &rest[9 + len..];
    }
    pings
}
