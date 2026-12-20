//! Zero-copy sends for large writes on a TCP connection (io_uring
//! `SEND_ZC`), turned on by `tcp_tx_zerocopy` on `Server` and `Endpoint`.
//!
//! A write of at least the threshold is copied once into a buffer of its
//! own (`Bytes`), which the kernel then sends from without copying it again.
//! The kernel holds the buffer until the peer has acknowledged the data,
//! then says so; until then the buffer stays alive in a "releasing" queue.
//! At most [`MAX_RELEASING`] sends wait there, so a slow peer bounds the
//! memory zero-copy holds; past it, the next large write waits.
//!
//! Order is kept: a zero-copy send starts only after the writer's buffered
//! bytes are flushed, and any other write, flush or close waits until the
//! send in flight has been handed to the kernel.
//!
//! Where the driver can't send zero-copy (polling, or a kernel without
//! `SEND_ZC`, before Linux 6.0), compio or [`TcpSender`] sends the bytes the
//! ordinary way.

use std::cell::Cell;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use compio::BufResult;

/// How many sends may wait for the kernel to release their buffers, per
/// connection.
pub(crate) const MAX_RELEASING: usize = 8;

/// Resolves when the kernel no longer needs a send's buffer.
pub(crate) type Release = Pin<Box<dyn Future<Output = ()>>>;

/// Sends all of a buffer: resolves once every byte is with the kernel, with
/// the releases of the sends it took.
pub(crate) type Sending = Pin<Box<dyn Future<Output = io::Result<Vec<Release>>>>>;

/// Where a [`ZeroCopyWriter`] sends: a socket, or a test's fake.
pub(crate) trait ZeroCopySender {
    /// Starts sending all of `bytes`.
    fn send(&self, bytes: Bytes) -> Sending;
}

/// The zero-copy side of a connection's writer.
pub(crate) struct ZeroCopyWriter {
    /// Writes of at least this many bytes go zero-copy.
    threshold: usize,
    sender: Box<dyn ZeroCopySender>,
    /// The send in flight, if any.
    sending: Option<Sending>,
    /// Sends whose buffers the kernel still holds, oldest first.
    releasing: VecDeque<Release>,
}

impl ZeroCopyWriter {
    pub(crate) fn new(threshold: usize, sender: Box<dyn ZeroCopySender>) -> Self {
        ZeroCopyWriter {
            threshold,
            sender,
            sending: None,
            releasing: VecDeque::new(),
        }
    }

    /// Whether a write of `len` bytes goes zero-copy.
    pub(crate) fn takes(&self, len: usize) -> bool {
        len >= self.threshold
    }

    /// Waits until the send in flight, if any, is with the kernel, and
    /// forgets the buffers the kernel has released. Every write, flush and
    /// close calls it first, so bytes go out in order.
    pub(crate) fn poll_sent(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(sending) = &mut self.sending {
            let sent = ready!(sending.as_mut().poll(cx));
            self.sending = None;
            self.releasing.extend(sent?);
        }
        while let Some(release) = self.releasing.front_mut() {
            if release.as_mut().poll(cx).is_pending() {
                break;
            }
            self.releasing.pop_front();
        }
        Poll::Ready(Ok(()))
    }

    /// Waits until fewer than [`MAX_RELEASING`] sends hold buffers.
    pub(crate) fn poll_room(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        while self.releasing.len() >= MAX_RELEASING {
            let oldest = self.releasing.front_mut().expect("not empty");
            ready!(oldest.as_mut().poll(cx));
            self.releasing.pop_front();
        }
        Poll::Ready(())
    }

    /// Starts sending a copy of `data`. Call only after
    /// [`poll_sent`](Self::poll_sent) and [`poll_room`](Self::poll_room).
    pub(crate) fn start(&mut self, data: &[u8]) {
        debug_assert!(self.sending.is_none());
        self.sending = Some(self.sender.send(Bytes::copy_from_slice(data)));
    }
}

/// Zero-copy sends on a compio TCP socket.
pub(crate) struct TcpSender {
    socket: compio::net::TcpStream,
    /// Cleared once the kernel turns `SEND_ZC` down: later sends are
    /// ordinary.
    zerocopy: Rc<Cell<bool>>,
}

impl TcpSender {
    pub(crate) fn new(socket: compio::net::TcpStream) -> Self {
        TcpSender {
            socket,
            zerocopy: Rc::new(Cell::new(true)),
        }
    }
}

impl ZeroCopySender for TcpSender {
    fn send(&self, bytes: Bytes) -> Sending {
        let socket = self.socket.clone();
        let zerocopy = self.zerocopy.clone();
        Box::pin(async move {
            use compio_io::{AsyncWriteExt, AsyncWriteZerocopy};
            let mut releases: Vec<Release> = Vec::new();
            let mut at = 0;
            while at < bytes.len() {
                if !zerocopy.get() {
                    let mut writer = &socket;
                    let BufResult(written, _) = writer.write_all(bytes.slice(at..)).await;
                    written?;
                    break;
                }
                let mut writer = &socket;
                let BufResult(sent, release) = writer.write_zerocopy(bytes.slice(at..)).await;
                // The kernel may hold the buffer even after an error.
                releases.push(Box::pin(async move {
                    release.await;
                }));
                match sent {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => at += n,
                    Err(error) if send_zc_unsupported(&error) => zerocopy.set(false),
                    Err(error) => return Err(error),
                }
            }
            Ok(releases)
        })
    }
}

/// A kernel without `SEND_ZC` on io_uring turns it down with `EINVAL` or
/// `EOPNOTSUPP`.
fn send_zc_unsupported(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
    )
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::task::Waker;

    use super::*;

    /// A sender that records what it was given and finishes each send, and
    /// releases each buffer, only when the test says so.
    #[derive(Clone, Default)]
    struct Fake(Rc<RefCell<FakeState>>);

    #[derive(Default)]
    struct FakeState {
        sent: Vec<Bytes>,
        /// Sends finished so far, and their result.
        finished: usize,
        fail: bool,
        /// Buffers released so far.
        released: usize,
    }

    impl ZeroCopySender for Fake {
        fn send(&self, bytes: Bytes) -> Sending {
            let index = {
                let mut state = self.0.borrow_mut();
                state.sent.push(bytes);
                state.sent.len()
            };
            let state = self.0.clone();
            Box::pin(std::future::poll_fn(move |_| {
                let s = state.borrow();
                if s.finished < index {
                    return Poll::Pending;
                }
                if s.fail {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }
                let state = state.clone();
                let release: Release = Box::pin(std::future::poll_fn(move |_| {
                    if state.borrow().released >= index {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }));
                Poll::Ready(Ok(vec![release]))
            }))
        }
    }

    fn cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    #[test]
    fn only_large_writes_go_zero_copy() {
        let w = ZeroCopyWriter::new(16, Box::new(Fake::default()));
        assert!(!w.takes(15));
        assert!(w.takes(16));
        assert!(w.takes(1 << 20));
    }

    #[test]
    fn the_next_write_waits_for_the_send_in_flight() {
        let fake = Fake::default();
        let mut w = ZeroCopyWriter::new(4, Box::new(fake.clone()));
        assert!(w.poll_sent(&mut cx()).is_ready());
        w.start(b"abcdef");
        assert_eq!(fake.0.borrow().sent, [Bytes::from_static(b"abcdef")]);
        // Not with the kernel yet: anything else waits.
        assert!(w.poll_sent(&mut cx()).is_pending());
        fake.0.borrow_mut().finished = 1;
        assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
        // Sent, its buffer still held.
        assert_eq!(w.releasing.len(), 1);
        fake.0.borrow_mut().released = 1;
        assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
        assert!(w.releasing.is_empty());
    }

    #[test]
    fn a_failed_send_fails_the_next_write() {
        let fake = Fake::default();
        let mut w = ZeroCopyWriter::new(1, Box::new(fake.clone()));
        w.start(b"x");
        {
            let mut s = fake.0.borrow_mut();
            s.finished = 1;
            s.fail = true;
        }
        match w.poll_sent(&mut cx()) {
            Poll::Ready(Err(e)) => assert_eq!(e.kind(), io::ErrorKind::BrokenPipe),
            other => panic!("expected the send's error, got {other:?}"),
        }
        // Reported once; the writer is idle again.
        assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
    }

    #[test]
    fn at_most_max_releasing_buffers_are_held() {
        let fake = Fake::default();
        let mut w = ZeroCopyWriter::new(1, Box::new(fake.clone()));
        for i in 0..MAX_RELEASING {
            assert!(w.poll_room(&mut cx()).is_ready());
            w.start(b"x");
            fake.0.borrow_mut().finished = i + 1;
            assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
        }
        assert_eq!(w.releasing.len(), MAX_RELEASING);
        // Full: the next large write waits for the oldest buffer.
        assert!(w.poll_room(&mut cx()).is_pending());
        fake.0.borrow_mut().released = 1;
        assert!(w.poll_room(&mut cx()).is_ready());
        assert_eq!(w.releasing.len(), MAX_RELEASING - 1);
    }

    #[test]
    fn unsupported_errors_are_recognized() {
        assert!(send_zc_unsupported(&io::Error::from_raw_os_error(
            libc::EINVAL
        )));
        assert!(send_zc_unsupported(&io::Error::from_raw_os_error(
            libc::EOPNOTSUPP
        )));
        assert!(!send_zc_unsupported(&io::Error::from_raw_os_error(
            libc::EPIPE
        )));
        assert!(!send_zc_unsupported(&io::ErrorKind::Other.into()));
    }

    /// Real sockets: the bytes arrive whole and in order, large and small
    /// writes mixed, and the kernel releases every buffer.
    #[cfg(not(compio_sim))]
    #[test]
    fn tcp_sender_delivers_everything() {
        use compio::net::{TcpListener, TcpStream};
        use compio_io::AsyncReadExt;

        super::super::block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = TcpStream::connect(addr).await.unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            let sender = TcpSender::new(client);
            let payload: Vec<u8> = (0..(1 << 20)).map(|i| (i % 251) as u8).collect();
            let reading = compio::runtime::spawn(async move {
                let (read, got) = server.read_exact(Vec::with_capacity(1 << 20)).await.into();
                read.unwrap();
                got
            });
            let releases = sender.send(Bytes::from(payload.clone())).await.unwrap();
            assert!(!releases.is_empty());
            assert_eq!(reading.await.unwrap(), payload);
            for release in releases {
                release.await;
            }
            // After the kernel turns SEND_ZC down, sends are ordinary.
            sender.zerocopy.set(false);
            assert!(
                sender
                    .send(Bytes::from_static(b"x"))
                    .await
                    .unwrap()
                    .is_empty()
            );
        });
    }
}
