//! The call-transport boundary.
//!
//! Everything above this line — calls, flow control, deadlines, routing —
//! works on these traits and doesn't know which transport carries a call.
//! HTTP/2 (h2) implements them in [`super::http2`], for TCP, TLS, Unix sockets
//! and the in-process transport alike, and HTTP/3 (h3) in
//! `super::http3::stream`. The traits are crate-private.

use std::task::{Context, Poll};

use bytes::Bytes;
use http::{HeaderMap, Response};

use crate::codec::Chunk;
use crate::server::redirect::ReadAhead;

/// Why a stream failed: the peer reset it, or the connection broke.
#[derive(Debug, PartialEq, Eq)]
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

    /// Sends a whole response whose body is known as its head goes out:
    /// the head, then `body`, unless `head_only` (the answer to a `HEAD`
    /// request is the head alone). The body goes out beyond the window, as
    /// a call's last messages do.
    fn send_response(
        &mut self,
        head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        send_in_parts(self, head, body, head_only)
    }

    /// Ends the response after its data, without trailers: for responses
    /// whose status travels in the body, as grpc-web's does. Transports
    /// that can't end a body without a header block send empty trailers.
    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.send_trailers(HeaderMap::new())
    }

    /// The most metadata the client takes in one header block, if it said:
    /// its `SETTINGS_MAX_HEADER_LIST_SIZE`.
    fn peer_header_limit(&self) -> Option<u32> {
        None
    }

    /// Resets the stream: the response ends here, abruptly, with the
    /// HTTP/2 error `code` (`RST_STREAM`). HTTP/3 sends the matching H3
    /// error; HTTP/1.1, which has no stream resets, closes the connection.
    ///
    /// Every transport and wrapper implements it: there is no default, so a
    /// new wrapper can't forget to forward it.
    #[cfg_attr(
        not(compio_sim),
        allow(
            dead_code,
            reason = "only compio-sim's fault hooks reset a stream today"
        )
    )]
    fn reset(&mut self, code: u32);

    /// The window a relay keeps for the stream: how many request bytes it
    /// reads ahead of the owner slot, the stream's receive window. `0`, the
    /// default, for streams that are never relayed or have no window.
    fn receive_window(&self) -> usize {
        0
    }

    /// What was read of the request ahead of the handler, if anything.
    fn read_ahead(&self) -> Option<&ReadAhead> {
        None
    }

    /// What was read of the request ahead of the handler, to change it.
    fn read_ahead_mut(&mut self) -> Option<&mut ReadAhead> {
        None
    }

    /// Takes what was read of the request ahead of the handler: the call's
    /// engine starts with it.
    fn take_read_ahead(&mut self) -> Option<ReadAhead> {
        None
    }

    /// The call's service is shielded (`Service::is_shielded`): its handler
    /// may run on after the call ended for its client. A stream that ends a
    /// call handed to this slot with its last frame (`Hinted::handed`)
    /// leaves that to the call's task, which keeps its place on the
    /// connection that accepted it until its handler ends. Called on the
    /// stream a call runs on, its outermost wrapper; nothing, by default.
    fn shield(&mut self) {}
}

/// Sends a whole response on `stream` as a call's: its head, then `body`
/// as one data chunk, then the end of the body ([`ServerStream::send_response`]
/// for streams with nothing better).
pub(crate) fn send_in_parts<S: ServerStream + ?Sized>(
    stream: &mut S,
    head: Response<()>,
    body: Bytes,
    head_only: bool,
) -> Result<(), StreamGone> {
    if head_only || body.is_empty() {
        return stream.send_headers(head, true);
    }
    stream.send_headers(head, false)?;
    stream.send_data(Chunk::raw(body))?;
    stream.finish_body()
}
