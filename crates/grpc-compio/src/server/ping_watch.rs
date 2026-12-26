//! What keep-alive enforcement needs from the bytes of an HTTP/2 server
//! connection, which h2 doesn't report: the client's PINGs (h2 answers them
//! itself), and the HEADERS and DATA frames the server sends.
//!
//! It also lets the server's GOAWAY for too many pings say why: h2 sends a
//! GOAWAY without debug data, and clients slow their pings only when it
//! says `too_many_pings` (gRFC A8). Once asked, [`PingWatch`] rewrites the
//! next ENHANCE_YOUR_CALM GOAWAY h2 writes to carry it.
//!
//! And it keeps DATA the client sends after its own RST_STREAM from h2, which
//! would close the connection over it (see [`late_data`]).

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::transport::frames::{Frames, HEADER_LEN, payload_len};

use self::late_data::LateData;

/// The client connection preface, which comes before the client's frames.
const PREFACE_LEN: usize = 24;

/// HTTP/2's initial stream window, until [`PingWatch::late_data_limits`].
const DEFAULT_WINDOW: u32 = 65_535;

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
    /// DATA the client sends after its own RST_STREAM, kept from h2.
    late: LateData,
    /// Bytes read that start a frame header not yet whole.
    unread: Vec<u8>,
    /// Bytes read and looked at, to go on to h2.
    passing: Vec<u8>,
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
                late: LateData::new(PREFACE_LEN, late_data::MIN_REMEMBERED, DEFAULT_WINDOW),
                unread: Vec::new(),
                passing: Vec::new(),
            },
            seen,
        )
    }

    /// Keeps the late DATA of up to `resets` streams the client reset from
    /// h2 (at least [`late_data::MIN_REMEMBERED`], at most
    /// [`late_data::MAX_REMEMBERED`]), up to `window` bytes on each: the
    /// largest stream window the server grants.
    pub(crate) fn late_data_limits(mut self, resets: usize, window: u32) -> Self {
        let resets = resets.clamp(late_data::MIN_REMEMBERED, late_data::MAX_REMEMBERED);
        self.late = LateData::new(PREFACE_LEN, resets, window);
        self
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

impl<I: AsyncRead + AsyncWrite + Unpin> AsyncRead for PingWatch<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        // Answers late DATA now if the writes allow it; otherwise the next
        // write or flush does.
        if let Poll::Ready(Err(e)) = this.poll_answer(cx) {
            return Poll::Ready(Err(e));
        }
        loop {
            if !this.passing.is_empty() {
                let before = buf.filled().len();
                let n = this.passing.len().min(buf.remaining());
                buf.put_slice(&this.passing[..n]);
                this.count_read(before, buf);
                this.passing.drain(..n);
                break;
            }
            let before = buf.filled().len();
            if this.unread.is_empty() {
                ready!(Pin::new(&mut this.io).poll_read(cx, buf))?;
                let read = &mut buf.filled_mut()[before..];
                if read.is_empty() {
                    return Poll::Ready(Ok(())); // the end
                }
                let pass = this.late.filter(read);
                this.unread.extend_from_slice(&read[pass..]);
                buf.set_filled(before + pass);
                this.count_read(before, buf);
                if pass > 0 {
                    break;
                }
            } else {
                // A frame header started in the last read: the rest of it
                // comes into a buffer of our own, so that it is whole
                // before it goes on, whatever room `buf` has.
                let mut more = [0u8; 64];
                let mut small = ReadBuf::new(&mut more);
                ready!(Pin::new(&mut this.io).poll_read(cx, &mut small))?;
                let mut bytes = std::mem::take(&mut this.unread);
                if small.filled().is_empty() {
                    // The end, inside a header: h2 sees it as it came.
                    this.passing = bytes;
                    continue;
                }
                bytes.extend_from_slice(small.filled());
                let pass = this.late.filter(&mut bytes);
                this.unread = bytes.split_off(pass);
                this.passing = bytes;
            }
        }
        if let Poll::Ready(Err(e)) = this.poll_answer(cx) {
            return Poll::Ready(Err(e));
        }
        Poll::Ready(Ok(()))
    }
}

impl<I> PingWatch<I> {
    /// Counts the client's PINGs among the bytes of `buf` from `before` on,
    /// which go on to h2.
    fn count_read(&mut self, before: usize, buf: &ReadBuf<'_>) {
        let seen = &self.seen;
        self.read.scan(&buf.filled()[before..], |ty, flags, _| {
            if ty == PING && flags & ACK == 0 {
                seen.pings.set(seen.pings.get() + 1);
                #[cfg(compio_sim)]
                {
                    use crate::rt::sim::timing::{PingKind, Side, ping};
                    ping(Side::Server, PingKind::Received);
                }
            }
        });
    }
}

impl<I: AsyncWrite + Unpin> PingWatch<I> {
    /// Writes the answer to late DATA (see [`late_data`]) once the bytes
    /// written are at a frame boundary, and what is left of an earlier one;
    /// ready at once if there is nothing to write yet.
    fn poll_answer(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let answer = self.late.has_answer() && self.held.is_none() && self.written.at_boundary();
        if !answer && self.out.is_empty() {
            return Poll::Ready(Ok(()));
        }
        ready!(self.poll_out(cx))?;
        if answer {
            self.late.answer(&mut self.out);
            ready!(self.poll_out(cx))?;
        }
        // h2 may have nothing to write for a while: the answer goes out now.
        Pin::new(&mut self.io).poll_flush(cx)
    }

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
        ready!(this.poll_answer(cx))?;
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
        ready!(self.poll_answer(cx))?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_out(cx))?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

mod late_data;

#[cfg(test)]
mod tests;
