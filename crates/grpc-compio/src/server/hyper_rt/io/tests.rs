use std::io::IoSlice;
use std::pin::pin;

use hyper::rt::{Read, Write};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::rt;

fn noop() -> Context<'static> {
    Context::from_waker(std::task::Waker::noop())
}

#[test]
fn reads_and_writes_go_through() {
    rt::test(|| async {
        let (ours, mut theirs) = tokio::io::duplex(64);
        let mut io = pin!(HyperIo(ours));
        theirs.write_all(b"hello").await.unwrap();
        let mut raw = [0u8; 8];
        let mut buf = hyper::rt::ReadBuf::new(&mut raw);
        std::future::poll_fn(|cx| io.as_mut().poll_read(cx, buf.unfilled()))
            .await
            .unwrap();
        assert_eq!(buf.filled(), b"hello");

        assert!(io.is_write_vectored());
        let written = std::future::poll_fn(|cx| io.as_mut().poll_write(cx, b"one"))
            .await
            .unwrap();
        assert_eq!(written, 3);
        let slices = [IoSlice::new(b"two")];
        let written = std::future::poll_fn(|cx| io.as_mut().poll_write_vectored(cx, &slices))
            .await
            .unwrap();
        assert_eq!(written, 3);
        std::future::poll_fn(|cx| io.as_mut().poll_flush(cx))
            .await
            .unwrap();
        std::future::poll_fn(|cx| io.as_mut().poll_shutdown(cx))
            .await
            .unwrap();
        let mut got = Vec::new();
        theirs.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"onetwo");
    });
}

#[test]
fn a_read_waits_and_fails_as_the_stream_does() {
    let mut io = HyperIo(Failing);
    let mut raw = [0u8; 8];
    let mut buf = hyper::rt::ReadBuf::new(&mut raw);
    let read = Pin::new(&mut io).poll_read(&mut noop(), buf.unfilled());
    assert!(matches!(read, Poll::Ready(Err(_))));

    let (ours, _theirs) = tokio::io::duplex(64);
    let mut io = HyperIo(ours);
    let read = Pin::new(&mut io).poll_read(&mut noop(), buf.unfilled());
    assert!(read.is_pending());
}

/// Fails every read.
struct Failing;

impl AsyncRead for Failing {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
    }
}
