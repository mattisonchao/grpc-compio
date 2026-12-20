//! `Streaming<T>`: a stream of decoded messages, on either side of a call.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;

use super::{Decoder, decode_message};
use crate::Status;
use crate::metadata::MetadataMap;

#[cfg(test)]
mod streaming_tests;

/// Where a `Streaming` gets its raw messages: the server side of a call or
/// the client side of a response.
pub(crate) trait MessageSource {
    /// The next message (without its prefix), `None` at the end.
    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>>;

    /// The trailers, once the messages have ended. `None` when the source has
    /// none (the server side of a call).
    fn poll_trailers(
        &mut self,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<Option<MetadataMap>, Status>> {
        Poll::Ready(Ok(None))
    }

    /// Bytes received and not yet handed out.
    fn buffered(&self) -> usize;

    /// The peer has sent everything, and everything has been handed out.
    fn is_end_stream(&self) -> bool;
}

/// A stream of messages from the other side of a call, as tonic's
/// `Streaming`.
///
/// HTTP/2 window space for a message goes back to the peer only when the
/// message is taken from here, so not reading holds back this stream alone:
/// the peer stops after one stream window, and other calls keep flowing.
pub struct Streaming<T> {
    source: Box<dyn MessageSource>,
    decoder: Box<dyn Decoder<Item = T, Error = Status>>,
    ended: bool,
}

impl<T> fmt::Debug for Streaming<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Streaming")
            .field("buffered_bytes", &self.source.buffered())
            .field("ended", &self.ended)
            .finish()
    }
}

impl<T> Streaming<T> {
    pub(crate) fn new(
        source: Box<dyn MessageSource>,
        decoder: impl Decoder<Item = T, Error = Status> + 'static,
    ) -> Self {
        Streaming {
            source,
            decoder: Box::new(decoder),
            ended: false,
        }
    }

    /// The next message, or `None` once the peer has sent them all.
    ///
    /// An error is the call's final status: the peer reset the call, a
    /// message was malformed or over the size limit, or the call has ended.
    pub async fn message(&mut self) -> Result<Option<T>, Status> {
        std::future::poll_fn(|cx| self.poll_message(cx)).await
    }

    /// The trailers the peer sent after its last message. On the server side
    /// of a call there are none, and this returns `Ok(None)`.
    pub async fn trailers(&mut self) -> Result<Option<MetadataMap>, Status> {
        // Drain the messages first, as tonic does.
        while self.message().await?.is_some() {}
        std::future::poll_fn(|cx| self.source.poll_trailers(cx)).await
    }

    /// Bytes received and not yet taken as messages.
    pub fn buffered_bytes(&self) -> usize {
        self.source.buffered()
    }

    /// Whether the peer has sent everything and every message has been taken.
    pub fn is_end_stream(&self) -> bool {
        self.ended || self.source.is_end_stream()
    }

    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<T>, Status>> {
        if self.ended {
            return Poll::Ready(Ok(None));
        }
        let message = match self.source.poll_message(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Ok(Some(bytes))) => bytes,
            Poll::Ready(Ok(None)) => {
                self.ended = true;
                return Poll::Ready(Ok(None));
            }
            Poll::Ready(Err(status)) => {
                self.ended = true;
                return Poll::Ready(Err(status));
            }
        };
        Poll::Ready(decode_message(&mut DynDecoder(&mut *self.decoder), message).map(Some))
    }
}

impl<T> Stream for Streaming<T> {
    type Item = Result<T, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // `Streaming` is `Unpin`: its fields are boxes.
        self.get_mut()
            .poll_message(cx)
            .map(|result| result.transpose())
    }
}

/// Lets `decode_message` take a boxed decoder.
struct DynDecoder<'a, T>(&'a mut dyn Decoder<Item = T, Error = Status>);

impl<T> Decoder for DynDecoder<'_, T> {
    type Item = T;
    type Error = Status;

    fn decode(&mut self, src: &mut super::DecodeBuf<'_>) -> Result<Option<T>, Status> {
        self.0.decode(src)
    }

    fn buffer_settings(&self) -> super::BufferSettings {
        self.0.buffer_settings()
    }
}
