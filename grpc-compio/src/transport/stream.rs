//! The call-transport boundary.
//!
//! Everything above this line — calls, flow control, deadlines, routing —
//! works on these traits and doesn't know which transport carries a call.
//! HTTP/2 (h2) implements them in [`super::http2`]; HTTP/3 and the
//! in-process transport follow in 0.2. The traits stay crate-private until a
//! second network transport has shaped them.

use std::task::{Context, Poll};

use bytes::Bytes;
use http::{HeaderMap, Response};

use crate::codec::Chunk;

/// Why a stream failed: the peer reset it, or the connection broke.
#[derive(Debug)]
pub(crate) struct StreamGone;

/// The server side of one call's stream: the request body coming in, and the
/// response going out.
pub(crate) trait ServerStream: 'static {
    /// The next piece of the request body, `None` at its end.
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>>;

    /// Gives `n` bytes of received data back to the peer's send window.
    fn release_capacity(&mut self, n: usize);

    /// Ready when the peer resets the stream or the connection breaks.
    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()>;

    /// Sends the response headers. With `end`, they are the whole response
    /// (Trailers-Only).
    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone>;

    /// Ready once the stream can take `len` more bytes of data; asks the
    /// transport for that room first.
    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>>;

    /// Sends one framed message. Call after `poll_capacity` is ready.
    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone>;

    /// Ends the response with trailers.
    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone>;

    /// Resets the stream with CANCEL.
    fn cancel(&mut self);
}
