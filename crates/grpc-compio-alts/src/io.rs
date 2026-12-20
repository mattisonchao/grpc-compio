//! [`AltsIo`]: a byte stream whose bytes travel in ALTS record protocol
//! frames over another stream.

use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use bytes::Buf;
use bytes::Bytes;
use bytes::BytesMut;
use grpc_compio::transport::AsyncRead;
use grpc_compio::transport::AsyncWrite;
use grpc_compio::transport::ReadBuf;

use crate::record::Protector;
use crate::record::RecordError;

/// How many bytes one read from the inner stream asks for.
const READ_CHUNK: usize = 16 * 1024;

/// A stream secured by the record protocol: what is written is sealed into
/// frames on `S`, and frames read from `S` are opened.
///
/// Writes are coalesced into frames of up to the protector's frame size; a
/// flush (or a full frame) seals what is buffered. A record protocol error
/// is an [`io::ErrorKind::InvalidData`] error, and the direction it happened
/// on fails from then on.
pub(crate) struct AltsIo<S> {
    io: S,
    protector: Protector,
    /// Bytes read from `io` that don't make a whole frame yet.
    incoming: BytesMut,
    /// An opened frame's plaintext not yet returned.
    plaintext: Bytes,
    /// `io` reached its end.
    read_eof: bool,
    read_error: Option<RecordError>,
    /// Written plaintext not sealed yet, less than one frame's worth.
    unsealed: BytesMut,
    /// Sealed frames not yet written to `io`.
    outgoing: BytesMut,
    write_error: Option<RecordError>,
}

impl<S> AltsIo<S> {
    /// Secures `io` with `protector`. `leftover` is what the handshake read
    /// from `io` past its own last message: the peer's first frames, opened
    /// before anything else is read.
    pub(crate) fn new(io: S, protector: Protector, leftover: Bytes) -> Self {
        AltsIo {
            io,
            protector,
            incoming: BytesMut::from(leftover),
            plaintext: Bytes::new(),
            read_eof: false,
            read_error: None,
            unsealed: BytesMut::new(),
            outgoing: BytesMut::new(),
            write_error: None,
        }
    }

    /// Seals whatever plaintext is buffered.
    fn seal_buffered(&mut self) -> io::Result<()> {
        if let Some(err) = &self.write_error {
            return Err(invalid_data(err.clone()));
        }
        if self.unsealed.is_empty() {
            return Ok(());
        }
        let result = self.protector.seal(&self.unsealed, &mut self.outgoing);
        self.unsealed.clear();
        result.map_err(|err| {
            self.write_error = Some(err.clone());
            invalid_data(err)
        })
    }
}

impl<S: AsyncWrite + Unpin> AltsIo<S> {
    /// Writes every sealed frame to `io`.
    fn poll_write_out(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.outgoing.is_empty() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.outgoing))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.outgoing.advance(n);
        }
        Poll::Ready(Ok(()))
    }

    /// Seals what is buffered and writes it all to `io`.
    fn poll_seal_and_write_out(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.seal_buffered()?;
        self.poll_write_out(cx)
    }
}

fn invalid_data(err: RecordError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}

impl<S: AsyncRead + Unpin> AsyncRead for AltsIo<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if !this.plaintext.is_empty() {
                let n = this.plaintext.len().min(buf.remaining());
                buf.put_slice(&this.plaintext.split_to(n));
                return Poll::Ready(Ok(()));
            }
            if let Some(err) = &this.read_error {
                return Poll::Ready(Err(invalid_data(err.clone())));
            }
            match this.protector.open(&mut this.incoming) {
                // An empty frame carries nothing: look for the next.
                Ok(Some(plaintext)) => {
                    this.plaintext = plaintext;
                    continue;
                }
                Ok(None) => {}
                Err(err) => {
                    this.read_error = Some(err.clone());
                    return Poll::Ready(Err(invalid_data(err)));
                }
            }
            if this.read_eof {
                if this.incoming.is_empty() {
                    return Poll::Ready(Ok(()));
                }
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the ALTS peer closed the connection in the middle of a frame",
                )));
            }
            let start = this.incoming.len();
            this.incoming.resize(start + READ_CHUNK, 0);
            let mut read = ReadBuf::new(&mut this.incoming[start..]);
            let result = Pin::new(&mut this.io).poll_read(cx, &mut read);
            let filled = read.filled().len();
            this.incoming.truncate(start + filled);
            ready!(result)?;
            if filled == 0 {
                this.read_eof = true;
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for AltsIo<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(err) = &this.write_error {
            return Poll::Ready(Err(invalid_data(err.clone())));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        // At most one frame waits to be written: write it before taking more.
        ready!(this.poll_write_out(cx))?;
        let room = this.protector.max_plaintext() - this.unsealed.len();
        let n = buf.len().min(room);
        this.unsealed.extend_from_slice(&buf[..n]);
        if this.unsealed.len() == this.protector.max_plaintext() {
            // A full frame: seal it now. Writing it waits for the next call.
            this.seal_buffered()?;
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_seal_and_write_out(cx))?;
        Pin::new(&mut this.io).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_seal_and_write_out(cx))?;
        Pin::new(&mut this.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests;
