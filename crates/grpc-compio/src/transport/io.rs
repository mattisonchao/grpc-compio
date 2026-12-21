//! I/O that notes when it last read, for keep-alive and idle timers, how
//! much, for the BDP estimator, and what the peer's SETTINGS say (see
//! [`PeerSettings`]).

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};
use std::time::Instant;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::peer_settings::PeerSettings;
use crate::rt;

pub(crate) struct TrackedIo<I> {
    io: I,
    last_read: Rc<Cell<Instant>>,
    /// Set once the peer's first frame, SETTINGS, has come whole: an HTTP/2
    /// peer has spoken (and not, say, a TLS alert or an HTTP/1 reply), and
    /// what it says (its limits) is known.
    has_read: Rc<Cell<bool>>,
    /// The first bytes read, up to a frame header's type byte.
    head: u8,
    /// The peer's first frame shows to be SETTINGS.
    settings_first: bool,
    /// Bytes read so far.
    read: Rc<Cell<u64>>,
    /// Set once the peer's first SETTINGS frame has been read whole, past a
    /// client's preface: until then a server's connection is still in its
    /// handshake, as gRPC C++'s HTTP/2 settings handshaker has it.
    peer_settings_known: Rc<Cell<bool>>,
    settings: PeerSettings,
    /// The peer's `SETTINGS_MAX_HEADER_LIST_SIZE`, as `settings` last saw.
    max_header_list_size: Rc<Cell<Option<u32>>>,
    /// What h2 has yet to read, from `taken` on, when `settings` rewrites
    /// what comes.
    pending: Vec<u8>,
    taken: usize,
    /// Rewrites what h2 sends, until its first SETTINGS are past.
    own: Option<PeerSettings>,
    /// Rewritten bytes not written yet, from `written` on.
    outgoing: Vec<u8>,
    written: usize,
}

impl<I> TrackedIo<I> {
    /// Wraps `io`: `settings` follows what the peer sends, and `own`, if it
    /// [rewrites](PeerSettings::rewrites) anything, what h2 sends.
    pub(crate) fn new(
        io: I,
        settings: PeerSettings,
        own: PeerSettings,
    ) -> (Self, Rc<Cell<Instant>>) {
        let last_read = Rc::new(Cell::new(rt::now()));
        (
            TrackedIo {
                io,
                last_read: last_read.clone(),
                has_read: Rc::default(),
                head: 0,
                settings_first: false,
                read: Rc::default(),
                peer_settings_known: Rc::default(),
                settings,
                max_header_list_size: Rc::default(),
                pending: Vec::new(),
                taken: 0,
                own: own.rewrites().then_some(own),
                outgoing: Vec::new(),
                written: 0,
            },
            last_read,
        )
    }

    /// Set once the peer's first frame shows to be SETTINGS: the peer
    /// speaks HTTP/2 and has sent its preface.
    #[cfg(feature = "client")]
    pub(crate) fn has_read(&self) -> Rc<Cell<bool>> {
        self.has_read.clone()
    }

    /// Set once the peer's first SETTINGS frame has been read whole.
    #[cfg(feature = "server")]
    pub(crate) fn peer_settings_known(&self) -> Rc<Cell<bool>> {
        self.peer_settings_known.clone()
    }

    /// The count of bytes read so far.
    pub(crate) fn bytes_read(&self) -> Rc<Cell<u64>> {
        self.read.clone()
    }

    /// The `SETTINGS_MAX_HEADER_LIST_SIZE` the peer announced, once it has.
    pub(crate) fn max_header_list_size(&self) -> Rc<Cell<Option<u32>>> {
        self.max_header_list_size.clone()
    }
}

impl<I: AsyncRead + Unpin> TrackedIo<I> {
    /// Reads from the peer into `buf` what h2 is to read: the bytes as they
    /// came, or as the peer settings reader rewrote them.
    fn read_for_h2(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if !self.settings.rewrites() {
            let before = buf.filled().len();
            ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
            let fresh = &buf.filled()[before..];
            self.read.set(self.read.get() + fresh.len() as u64);
            self.settings.read(fresh, None);
            return Poll::Ready(Ok(()));
        }
        // Rewriting holds back an incomplete frame header or setting, so a
        // read may leave nothing for h2: read again then, since giving it
        // no bytes would say the connection ended.
        while self.taken == self.pending.len() {
            self.pending.clear();
            self.taken = 0;
            let before = buf.filled().len();
            ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
            let fresh = &buf.filled()[before..];
            if fresh.is_empty() {
                return Poll::Ready(Ok(()));
            }
            self.read.set(self.read.get() + fresh.len() as u64);
            self.settings.read(fresh, Some(&mut self.pending));
            buf.set_filled(before);
        }
        let n = buf.remaining().min(self.pending.len() - self.taken);
        buf.put_slice(&self.pending[self.taken..self.taken + n]);
        self.taken += n;
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for TrackedIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(self.read_for_h2(cx, buf))?;
        let n = buf.filled().len() - before;
        if n > 0 {
            self.last_read.set(rt::now());
            let announced = self.settings.max_header_list_size();
            self.max_header_list_size.set(announced);
            // The frame header's type is its fourth byte; SETTINGS is 0x4.
            let fresh = &buf.filled()[before..];
            let seen = usize::from(self.head);
            if seen < 4 {
                if let Some(&0x4) = fresh.get(3 - seen) {
                    self.settings_first = true;
                }
                self.head = (seen + n).min(4) as u8;
            }
            if self.settings_first && !self.has_read.get() && self.settings.settings_known() {
                self.has_read.set(true);
            }
            if !self.peer_settings_known.get() && self.settings.settings_known() {
                self.peer_settings_known.set(true);
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> TrackedIo<I> {
    /// Writes out the rewritten bytes still waiting.
    fn poll_outgoing(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.written < self.outgoing.len() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.outgoing[self.written..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.written += n;
        }
        self.outgoing.clear();
        self.written = 0;
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for TrackedIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.own.is_some() {
            // Until h2's first SETTINGS are past, its bytes go through
            // `own` and out from `outgoing`.
            ready!(this.poll_outgoing(cx))?;
            let mut own = this.own.take().expect("checked above");
            if !own.past_first_settings() {
                own.read(buf, Some(&mut this.outgoing));
                this.own = Some(own);
                // Out now if it can; `poll_flush` sees to the rest.
                if let Poll::Ready(Err(e)) = this.poll_outgoing(cx) {
                    return Poll::Ready(Err(e));
                }
                return Poll::Ready(Ok(buf.len()));
            }
        }
        Pin::new(&mut this.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_outgoing(cx))?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_outgoing(cx))?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
