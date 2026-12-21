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
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()), // coverage: unreachable (os: the kernel reports a zero-length zerocopy send)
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
mod tests;

#[cfg(all(test, not(compio_sim)))]
mod send_tests;
