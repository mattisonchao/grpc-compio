//! What keep-alive enforcement needs from the bytes of an HTTP/2 server
//! connection, which h2 doesn't report: the client's PINGs (h2 answers them
//! itself), and the HEADERS and DATA frames the server sends.
//!
//! It also lets the server's GOAWAY for too many pings say why: h2 sends a
//! GOAWAY without debug data, and clients slow their pings only when it
//! says `too_many_pings` (gRFC A8). Once asked, [`PingWatch`] rewrites the
//! next ENHANCE_YOUR_CALM GOAWAY h2 writes to carry it.

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::transport::frames::{Frames, HEADER_LEN, payload_len};

/// The client connection preface, which comes before the client's frames.
const PREFACE_LEN: usize = 24;

const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const PING: u8 = 0x6;
const GOAWAY: u8 = 0x7;
const ACK: u8 = 0x1;
const ENHANCE_YOUR_CALM: u32 = 0xb;

/// The debug data of a GOAWAY for too many pings, as clients look for it.
pub(crate) const TOO_MANY_PINGS: &[u8] = b"too_many_pings";

/// What [`PingWatch`] saw, shared with the connection's driver.
#[derive(Debug, Default)]
pub(crate) struct Seen {
    /// PINGs the client sent (not its ACKs of ours).
    pings: Cell<u64>,
    /// HEADERS and DATA frames the server sent.
    sent: Cell<u64>,
    /// Whether the next ENHANCE_YOUR_CALM GOAWAY should say
    /// `too_many_pings`.
    calm: Cell<bool>,
}

impl Seen {
    pub(crate) fn pings(&self) -> u64 {
        self.pings.get()
    }

    pub(crate) fn sent(&self) -> u64 {
        self.sent.get()
    }

    /// Has the next ENHANCE_YOUR_CALM GOAWAY say `too_many_pings`.
    pub(crate) fn calm(&self) {
        self.calm.set(true);
    }
}

/// An HTTP/2 server connection's I/O, watched for keep-alive enforcement.
pub(crate) struct PingWatch<I> {
    io: I,
    seen: Rc<Seen>,
    read: Frames,
    written: Frames,
    /// While a GOAWAY is to be rewritten, the frame h2 started writing,
    /// held until it shows whether it is that GOAWAY.
    held: Option<Vec<u8>>,
    /// Rewritten bytes not yet written, and how many are.
    out: Vec<u8>,
    out_done: usize,
}

impl<I> PingWatch<I> {
    pub(crate) fn new(io: I) -> (Self, Rc<Seen>) {
        let seen = Rc::<Seen>::default();
        (
            PingWatch {
                io,
                seen: seen.clone(),
                read: Frames::after(PREFACE_LEN),
                written: Frames::default(),
                held: None,
                out: Vec::new(),
                out_done: 0,
            },
            seen,
        )
    }

    /// Takes bytes h2 wrote, returning how many it took. While a GOAWAY is
    /// to be rewritten, a frame starting is held until its header shows
    /// whether it is that GOAWAY; passed-through bytes then stop at the next
    /// frame, so each frame starts a write.
    fn take_written(&mut self, buf: &[u8]) -> Took {
        let rewriting = self.seen.calm.get() && self.written.at_boundary();
        if self.held.is_none() && !rewriting {
            let through = if self.seen.calm.get() {
                self.bytes_to_boundary(buf).unwrap_or(buf.len())
            } else {
                buf.len()
            };
            return Took::Through(through);
        }
        let held = self.held.get_or_insert_with(Vec::new);
        let want = if held.len() < HEADER_LEN {
            HEADER_LEN
        } else {
            HEADER_LEN + 8
        };
        let n = (want - held.len()).min(buf.len());
        held.extend_from_slice(&buf[..n]);
        if held.len() == HEADER_LEN && !(held[3] == GOAWAY && payload_len(held) == 8) {
            // Some other frame: let it go as it is.
            let bytes = self.held.take().unwrap_or_default();
            self.count_written(&bytes);
            self.out = bytes;
            self.out_done = 0;
        } else if held.len() == HEADER_LEN + 8 {
            let frame = self.held.take().unwrap_or_default();
            self.written.scan(&frame, |_, _, _| {});
            let rewritten = with_reason(&frame);
            if rewritten.len() > frame.len() {
                self.seen.calm.set(false);
            }
            self.out = rewritten;
            self.out_done = 0;
        }
        Took::Held(n)
    }

    /// How many bytes of `buf` there are before the next frame starts in
    /// it, if one does (0 at a boundary).
    fn bytes_to_boundary(&self, buf: &[u8]) -> Option<usize> {
        let f = &self.written;
        if f.at_boundary() {
            return None; // coverage: unreachable (callers reach it only away from a frame boundary)
        }
        let in_header = HEADER_LEN - f.header_len;
        let to_end = if f.header_len > 0 {
            let mut h = f.header;
            let have = f.header_len;
            let n = in_header.min(buf.len());
            h[have..have + n].copy_from_slice(&buf[..n]);
            if have + n < HEADER_LEN {
                return None;
            }
            in_header + payload_len(&h)
        } else {
            f.payload_left
        };
        (to_end <= buf.len()).then_some(to_end)
    }

    fn count_written(&mut self, bytes: &[u8]) {
        let seen = &self.seen;
        self.written.scan(bytes, |ty, _, _| {
            if ty == HEADERS || ty == DATA {
                seen.sent.set(seen.sent.get() + 1);
            }
        });
    }
}

enum Took {
    /// Pass this many bytes through to the socket.
    Through(usize),
    /// This many bytes went into a held frame.
    Held(usize),
}

/// `frame`, a GOAWAY of 9 + 8 bytes, with ENHANCE_YOUR_CALM and
/// `too_many_pings` for debug data. A GOAWAY with another code is kept as
/// it is.
fn with_reason(frame: &[u8]) -> Vec<u8> {
    let code = u32::from_be_bytes([frame[13], frame[14], frame[15], frame[16]]);
    if code != ENHANCE_YOUR_CALM {
        return frame.to_vec();
    }
    let len = 8 + TOO_MANY_PINGS.len();
    let mut out = Vec::with_capacity(HEADER_LEN + len);
    out.extend_from_slice(&[(len >> 16) as u8, (len >> 8) as u8, len as u8]);
    out.extend_from_slice(&frame[3..]);
    out.extend_from_slice(TOO_MANY_PINGS);
    out
}

impl<I: AsyncRead + Unpin> AsyncRead for PingWatch<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        let this = &mut *self;
        let seen = &this.seen;
        this.read.scan(&buf.filled()[before..], |ty, flags, _| {
            if ty == PING && flags & ACK == 0 {
                seen.pings.set(seen.pings.get() + 1);
                #[cfg(compio_sim)]
                {
                    use crate::rt::sim::timing::{PingKind, Side, ping};
                    ping(Side::Server, PingKind::Received);
                }
            }
        });
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> PingWatch<I> {
    /// Writes out what a rewrite left; ready once nothing is left.
    fn poll_out(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.out_done < self.out.len() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.out[self.out_done..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.out_done += n;
        }
        self.out.clear();
        self.out_done = 0;
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for PingWatch<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        ready!(this.poll_out(cx))?;
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        match this.take_written(buf) {
            Took::Held(n) => Poll::Ready(Ok(n)),
            Took::Through(n) => {
                let n = ready!(Pin::new(&mut this.io).poll_write(cx, &buf[..n]))?;
                this.count_written(&buf[..n]);
                Poll::Ready(Ok(n))
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_out(cx))?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_out(cx))?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests;
