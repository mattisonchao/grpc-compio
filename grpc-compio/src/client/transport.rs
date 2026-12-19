//! The client's call-transport boundary.
//!
//! A call (`ClientStream`) and the connection that dials and redials
//! (`Connection`) work on these traits; HTTP/2 implements them on h2, and
//! HTTP/3 on h3.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use http::{HeaderMap, Request, StatusCode};

use super::stream::ClientStream;
use crate::Status;
use crate::codec::Chunk;

/// Why the client ends a stream early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reset {
    /// The call was cancelled (or its deadline passed).
    Cancel,
    /// The response has ended; the request needn't go on.
    NoError,
    /// The response broke gRPC's rules.
    ProtocolError,
}

/// The head of a response.
pub(crate) struct Head {
    pub(crate) status: StatusCode,
    pub(crate) headers: HeaderMap,
    /// The head is the whole response (Trailers-Only).
    pub(crate) end_stream: bool,
}

/// The stream of one call, on the client. `expired` tells whether the
/// call's deadline has passed, for the status of a stream the server reset.
pub(crate) trait CallStream {
    /// Ready once the stream can take `len` more bytes; asks the transport
    /// for that room first. `Err` means the stream can't send, and the
    /// response tells why.
    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize)
    -> Poll<Result<(), StreamClosed>>;

    /// Sends one piece of the request: framed messages. Called after
    /// `poll_capacity` is ready, or, to end the request, back to back; the
    /// transport holds what it can't send yet.
    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed>;

    /// Ends the request.
    fn close_send(&mut self);

    /// Ends the stream early, both ways.
    fn reset(&mut self, reset: Reset);

    /// The head of the response.
    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>>;

    /// The next piece of the response body, `None` at its end.
    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>>;

    /// The trailers, after the body.
    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>>;

    /// Gives `n` bytes of received data back to the server's send window.
    fn release_capacity(&mut self, n: usize);
}

/// The request stream can't send any more.
#[derive(Debug)]
pub(crate) struct StreamClosed;

/// Opening a call.
pub(crate) type OpenFuture = Pin<Box<dyn Future<Output = Result<ClientStream, Status>>>>;

/// A connection to a server, on which calls are opened.
pub(crate) trait ClientTransport {
    /// The connection has ended: the next call dials another.
    fn is_ended(&self) -> bool;

    /// Ready once the connection has ended.
    fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()>;

    /// Opens a call with request head `head`.
    fn open(
        self: Rc<Self>,
        head: Request<()>,
        deadline: Option<Instant>,
        max_message_len: usize,
    ) -> OpenFuture;

    /// Calls open or being opened on it.
    fn load(&self) -> usize;

    /// Whether a new call would stay under the server's limit of
    /// concurrent streams.
    fn has_room(&self) -> bool;

    /// Closes the connection: calls on it fail with `Cancelled`.
    fn close(&self);
}

impl dyn ClientTransport {
    /// Waits until the connection has ended.
    pub(crate) async fn ended(&self) {
        std::future::poll_fn(|cx| self.poll_ended(cx)).await
    }
}
