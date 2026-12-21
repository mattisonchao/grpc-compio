use std::io::IoSlice;

use super::*;

/// Takes every write, vectored ones whole, and reads as closed.
#[derive(Default)]
struct Sink {
    written: Vec<u8>,
    shut: bool,
}

impl AsyncRead for Sink {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Sink {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().written.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let mut n = 0;
        for buf in bufs {
            this.written.extend_from_slice(buf);
            n += buf.len();
        }
        Poll::Ready(Ok(n))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().shut = true;
        Poll::Ready(Ok(()))
    }
}

/// h2's handle passes vectored writes through whole, as the socket would.
#[test]
fn the_shared_handle_writes_vectored() {
    crate::rt::test(|| async {
        let (mut io, closing) = Shared::new(Sink::default());
        assert!(io.is_write_vectored());
        let n = io
            .write_vectored(&[IoSlice::new(b"ab"), IoSlice::new(b"cd")])
            .await
            .unwrap();
        assert_eq!(n, 4);
        io.flush().await.unwrap();
        assert_eq!(closing.0.borrow().written, b"abcd");
    });
}

/// While h2 still holds its handle the connection is still in use: closing
/// leaves it be, at once.
#[test]
fn closing_leaves_a_connection_h2_still_holds() {
    crate::rt::test(|| async {
        let (io, closing) = Shared::new(Sink::default());
        let started = rt::now();
        close(closing).await;
        assert!(rt::now() - started < LINGER);
        assert!(!io.0.borrow().shut, "not shut down under h2");
    });
}
