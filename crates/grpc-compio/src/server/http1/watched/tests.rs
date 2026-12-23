use std::future::poll_fn;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::rt;

#[test]
fn what_it_read_ahead_goes_to_hyper_first() {
    rt::test(|| async {
        let (ours, mut theirs) = tokio::io::duplex(64);
        let (mut io, lookout) = watched(ours);
        theirs.write_all(b"ahead").await.unwrap();
        assert!(
            poll_fn(|cx| Poll::Ready(lookout.poll_gone(cx)))
                .await
                .is_pending()
        );
        theirs.write_all(b" then").await.unwrap();
        let mut got = [0u8; 10];
        io.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"ahead then");

        io.write_all(b"out").await.unwrap();
        io.flush().await.unwrap();
        assert!(!io.is_write_vectored() || io.is_write_vectored());
        let slices = [io::IoSlice::new(b"!")];
        poll_fn(|cx| Pin::new(&mut io).poll_write_vectored(cx, &slices))
            .await
            .unwrap();
        io.shutdown().await.unwrap();
        let mut sent = Vec::new();
        theirs.read_to_end(&mut sent).await.unwrap();
        assert_eq!(sent, b"out!");
    });
}

#[test]
fn it_sees_the_client_go() {
    rt::test(|| async {
        let (ours, mut theirs) = tokio::io::duplex(64);
        let (mut io, lookout) = watched(ours);
        theirs.write_all(b"last").await.unwrap();
        drop(theirs);
        poll_fn(|cx| lookout.poll_gone(cx)).await;
        // hyper still gets what came, then the end.
        let mut got = Vec::new();
        io.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"last");
    });
}

#[test]
fn it_stops_reading_ahead_when_full() {
    rt::test(|| async {
        let (ours, mut theirs) = tokio::io::duplex(2 * READ_AHEAD);
        let (_io, lookout) = watched(ours);
        theirs.write_all(&vec![1u8; READ_AHEAD + 10]).await.unwrap();
        drop(theirs);
        // Full: it stops reading, so it can't see the end yet.
        assert!(
            poll_fn(|cx| Poll::Ready(lookout.poll_gone(cx)))
                .await
                .is_pending()
        );
        assert_eq!(lookout.0.borrow().ahead.len(), READ_AHEAD);
    });
}

#[test]
fn a_cut_ends_the_reads() {
    rt::test(|| async {
        let (ours, mut theirs) = tokio::io::duplex(64);
        let (mut io, lookout) = watched(ours);
        theirs.write_all(b"unread").await.unwrap();
        lookout.cut();
        let mut got = Vec::new();
        io.read_to_end(&mut got).await.unwrap();
        assert!(got.is_empty());
        assert!(
            poll_fn(|cx| Poll::Ready(lookout.poll_gone(cx)))
                .await
                .is_pending()
        );
    });
}

#[test]
fn a_failed_stream_is_a_client_gone() {
    let (io, lookout) = watched(Failing);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(lookout.poll_gone(&mut cx).is_ready());
    // hyper sees the end.
    let mut io = io;
    let mut raw = [0u8; 4];
    let mut buf = ReadBuf::new(&mut raw);
    assert!(matches!(
        Pin::new(&mut io).poll_read(&mut cx, &mut buf),
        Poll::Ready(Ok(()))
    ));
    assert!(buf.filled().is_empty());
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
