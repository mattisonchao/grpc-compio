//! Sees the server's GOAWAY as h2 reads it. h2 keeps a connection that got
//! one running for the streams it has, and reports nothing until a new
//! stream fails or the connection ends; gRPC C++ takes the connection out of
//! use as soon as the GOAWAY comes, streams in flight or not
//! (chttp2_transport.cc:1332-1401, `grpc_chttp2_add_incoming_goaway`), so
//! the channel leaves READY and new calls go elsewhere (#205).

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::transport::EndSignal;
use crate::transport::frames::{Frames, Scanned};

const GOAWAY: u8 = 0x7;

/// An HTTP/2 client connection's I/O, watched for the server's GOAWAY.
pub(crate) struct GoAwayWatch<I> {
    io: I,
    read: Frames,
    /// The first bytes of a GOAWAY's payload, while it is read: its last
    /// stream id and error code.
    goaway: Option<Vec<u8>>,
    /// The error code of the first GOAWAY, once read.
    seen: Rc<Cell<Option<u32>>>,
    /// Nudged once a GOAWAY is seen: the subchannel's driver looks again.
    ended: Rc<EndSignal>,
}

impl<I> GoAwayWatch<I> {
    /// Wraps `io`; the cell takes the error code of the first GOAWAY read.
    pub(crate) fn new(io: I, ended: Rc<EndSignal>) -> (Self, Rc<Cell<Option<u32>>>) {
        let seen = Rc::new(Cell::new(None));
        let watch = GoAwayWatch {
            io,
            read: Frames::default(),
            goaway: None,
            seen: seen.clone(),
            ended,
        };
        (watch, seen)
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for GoAwayWatch<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        let this = &mut *self;
        let (goaway, seen, ended) = (&mut this.goaway, &this.seen, &this.ended);
        this.read
            .scan_events(&buf.filled()[before..], |event| match event {
                Scanned::Header { ty, len, .. } => {
                    // A GOAWAY has at least 8 bytes; h2 rejects a shorter one.
                    *goaway = (ty == GOAWAY && len >= 8 && seen.get().is_none()).then(Vec::new);
                }
                Scanned::Payload(bytes) => {
                    if let Some(got) = goaway {
                        got.extend_from_slice(&bytes[..bytes.len().min(8 - got.len())]);
                        if got.len() == 8 {
                            let code = u32::from_be_bytes([got[4], got[5], got[6], got[7]]);
                            *goaway = None;
                            seen.set(Some(code));
                            ended.nudge();
                        }
                    }
                }
            });
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for GoAwayWatch<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests;
