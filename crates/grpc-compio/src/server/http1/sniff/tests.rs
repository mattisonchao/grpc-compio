use std::future::Future;
use std::pin::pin;
use std::task::Waker;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

/// Runs a future over in-memory I/O, which never waits.
fn ready<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    match pin!(future).poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("in-memory I/O waited"),
    }
}

/// Reads one byte at a time, as a slow client sends.
struct Trickle<'a>(&'a [u8]);

impl AsyncRead for Trickle<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Some((first, rest)) = self.0.split_first() {
            buf.put_slice(&[*first]);
            self.0 = rest;
        }
        Poll::Ready(Ok(()))
    }
}

#[test]
fn tells_http2_by_its_whole_preface() {
    let mut wire = PREFACE.to_vec();
    wire.extend_from_slice(b"\x00\x00\x00");
    let mut io = Trickle(&wire);
    let (protocol, prefix) = ready(sniff(&mut io)).unwrap();
    assert_eq!(protocol, Protocol::Http2);
    assert_eq!(&prefix[..], PREFACE);
}

#[test]
fn tells_http1_by_the_first_difference() {
    let mut io = Trickle(b"POST / HTTP/1.1\r\n");
    let (protocol, prefix) = ready(sniff(&mut io)).unwrap();
    assert_eq!(protocol, Protocol::Http1);
    assert_eq!(&prefix[..], b"PO");
    // A request that shares the preface's start.
    let mut io = Trickle(b"PRI / HTTP/1.1\r\n");
    let (protocol, prefix) = ready(sniff(&mut io)).unwrap();
    assert_eq!(protocol, Protocol::Http1);
    assert_eq!(&prefix[..], b"PRI /");
}

#[test]
fn a_client_gone_early_is_left_to_http2() {
    let mut io = Trickle(b"PRI");
    let (protocol, prefix) = ready(sniff(&mut io)).unwrap();
    assert_eq!(protocol, Protocol::Http2);
    assert_eq!(&prefix[..], b"PRI");
}

#[test]
fn replays_the_prefix_then_reads_and_writes_through() {
    let rest: &[u8] = b" world";
    let mut io = Prefixed::new(BytesMut::from(&b"hello"[..]), rest);
    let mut small = [0u8; 3];
    ready(io.read_exact(&mut small)).unwrap();
    assert_eq!(&small, b"hel");
    let mut all = Vec::new();
    ready(io.read_to_end(&mut all)).unwrap();
    assert_eq!(all, b"lo world");

    let mut out = Prefixed::new(BytesMut::new(), Vec::new());
    ready(out.write_all(b"ab")).unwrap();
    let slices = [io::IoSlice::new(b"c"), io::IoSlice::new(b"d")];
    let n = ready(out.write_vectored(&slices)).unwrap();
    assert!(n >= 1);
    assert_eq!(
        out.is_write_vectored(),
        Vec::<u8>::new().is_write_vectored()
    );
    ready(out.flush()).unwrap();
    ready(out.shutdown()).unwrap();
    assert!(out.io.starts_with(b"abc"));
}
