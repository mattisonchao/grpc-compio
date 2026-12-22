//! One request and its response on an HTTP/1.1 connection: what the
//! connection task and the call's stream ([`H1ServerStream`]) pass each
//! other.
//!
//! The connection task owns the socket. It puts the request body in, and
//! takes the encoded response out to write; the stream does the opposite.
//! Both sides are on one slot and never hold a borrow across an `.await`.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, Response, Version};

use super::codec::{self, Framing};
use crate::codec::Chunk;
use crate::server::stream::{ServerStream, StreamGone};

/// How much encoded response may wait to be written before the call's
/// sends wait.
const MAX_QUEUED_RESPONSE: usize = 64 * 1024;

#[derive(Default)]
struct State {
    // The request body, connection to call.
    body: VecDeque<Bytes>,
    /// Request bytes the call holds and hasn't given back.
    held: usize,
    body_ended: bool,
    /// The connection broke or the client closed it.
    gone: bool,
    /// The call's task, waiting for body, room or a reset.
    call: Option<Waker>,

    // The response, call to connection.
    out: VecDeque<Bytes>,
    queued: usize,
    head_sent: bool,
    framing: Option<Framing>,
    /// The response is complete.
    finished: bool,
    /// The connection closes after this response.
    close: bool,
    /// The call reset its stream: HTTP/1.1 has no stream resets, so the
    /// connection closes now, the response unfinished.
    aborted: bool,
    /// The connection task, waiting for response bytes or given-back room.
    connection: Option<Waker>,
}

impl State {
    fn wake_call(&mut self) {
        if let Some(waker) = self.call.take() {
            waker.wake();
        }
    }

    fn wake_connection(&mut self) {
        if let Some(waker) = self.connection.take() {
            waker.wake();
        }
    }

    fn push_out(&mut self, bytes: Bytes) {
        if bytes.is_empty() {
            return;
        }
        self.queued += bytes.len();
        self.out.push_back(bytes);
    }
}

/// The connection task's end of an exchange.
pub(crate) struct Exchange(Rc<RefCell<State>>);

/// The call's end of an exchange: the [`ServerStream`] of a call over
/// HTTP/1.1.
pub(crate) struct H1ServerStream {
    state: Rc<RefCell<State>>,
    /// HTTP/1.0 clients get a body that ends when the connection does.
    version: Version,
}

/// A new exchange for a request of `version`; `close` when the connection
/// closes after it.
pub(crate) fn pair(version: Version, close: bool) -> (Exchange, H1ServerStream) {
    let state = Rc::new(RefCell::new(State {
        close,
        ..State::default()
    }));
    (Exchange(state.clone()), H1ServerStream { state, version })
}

impl Exchange {
    /// A piece of the request body arrived.
    pub(crate) fn push_body(&self, data: Bytes) {
        let mut state = self.0.borrow_mut();
        state.held += data.len();
        state.body.push_back(data);
        state.wake_call();
    }

    /// The request body is complete.
    pub(crate) fn end_body(&self) {
        let mut state = self.0.borrow_mut();
        state.body_ended = true;
        state.wake_call();
    }

    /// Whether the call reset its stream, so the connection must close
    /// without finishing the response.
    pub(crate) fn aborted(&self) -> bool {
        self.0.borrow().aborted
    }

    /// The connection is gone: the call sees a reset.
    pub(crate) fn gone(&self) {
        let mut state = self.0.borrow_mut();
        state.gone = true;
        state.wake_call();
    }

    /// Ready when the call holds less than `window` bytes of request body,
    /// so more may be read.
    pub(crate) fn poll_room(&self, cx: &mut Context<'_>, window: usize) -> Poll<()> {
        let mut state = self.0.borrow_mut();
        if state.held < window {
            return Poll::Ready(());
        }
        state.connection = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Takes the response bytes queued so far into `into`. Ready with
    /// whether the response is complete once there is something to do;
    /// otherwise wakes the task when there is.
    pub(crate) fn poll_response(&self, cx: &mut Context<'_>, into: &mut Vec<Bytes>) -> Poll<bool> {
        let mut state = self.0.borrow_mut();
        if state.out.is_empty() && !state.finished {
            state.connection = Some(cx.waker().clone());
            return Poll::Pending;
        }
        into.extend(state.out.drain(..));
        state.queued = 0;
        state.wake_call();
        Poll::Ready(state.finished)
    }

    /// The connection is closing (the server is draining): the response
    /// says `connection: close` if its head isn't out yet.
    pub(crate) fn close_after(&self) {
        self.0.borrow_mut().close = true;
    }

    /// Whether the connection must close after the response: the request
    /// or the server said so, or the body runs until the connection ends.
    pub(crate) fn closes(&self) -> bool {
        let state = self.0.borrow();
        state.close || state.framing == Some(Framing::UntilClose)
    }
}

impl H1ServerStream {
    /// Ends the response: the last chunk, with `trailers` if any.
    fn finish(&mut self, trailers: Option<&HeaderMap>) -> Result<(), StreamGone> {
        let mut state = self.state.borrow_mut();
        if state.gone || state.finished || !state.head_sent {
            return Err(StreamGone);
        }
        if state.framing == Some(Framing::Chunked) {
            let empty = HeaderMap::new();
            state.push_out(codec::last_chunk(trailers.unwrap_or(&empty)));
        }
        state.finished = true;
        state.wake_connection();
        Ok(())
    }
}

impl ServerStream for H1ServerStream {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let mut state = self.state.borrow_mut();
        if let Some(data) = state.body.pop_front() {
            return Poll::Ready(Some(Ok(data)));
        }
        if state.body_ended {
            return Poll::Ready(None);
        }
        if state.gone {
            return Poll::Ready(Some(Err(StreamGone)));
        }
        state.call = Some(cx.waker().clone());
        Poll::Pending
    }

    fn release_capacity(&mut self, n: usize) {
        let mut state = self.state.borrow_mut();
        state.held = state.held.saturating_sub(n);
        state.wake_connection();
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.state.borrow_mut();
        if state.gone {
            return Poll::Ready(());
        }
        state.call = Some(cx.waker().clone());
        Poll::Pending
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        let mut state = self.state.borrow_mut();
        if state.gone || state.head_sent {
            return Err(StreamGone);
        }
        let framing = match (end, self.version) {
            (true, _) => Framing::Empty,
            (false, Version::HTTP_10) => Framing::UntilClose,
            (false, _) => Framing::Chunked,
        };
        let mut out = BytesMut::new();
        codec::encode_head(&head, framing, state.close, &mut out);
        state.push_out(out.freeze());
        state.head_sent = true;
        state.framing = Some(framing);
        state.finished = end;
        state.wake_connection();
        Ok(())
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, _len: usize) -> Poll<Result<(), StreamGone>> {
        let mut state = self.state.borrow_mut();
        if state.gone || state.finished {
            return Poll::Ready(Err(StreamGone));
        }
        if state.queued < MAX_QUEUED_RESPONSE {
            return Poll::Ready(Ok(()));
        }
        state.call = Some(cx.waker().clone());
        Poll::Pending
    }

    fn send_data(&mut self, mut chunk: Chunk) -> Result<(), StreamGone> {
        use bytes::Buf;

        let mut state = self.state.borrow_mut();
        if state.gone || state.finished || !state.head_sent {
            return Err(StreamGone);
        }
        let len = chunk.remaining();
        if len == 0 {
            return Ok(());
        }
        let data = chunk.copy_to_bytes(len);
        if state.framing == Some(Framing::Chunked) {
            state.push_out(codec::chunk_size_line(len));
            state.push_out(data);
            state.push_out(Bytes::from_static(codec::CRLF));
        } else {
            state.push_out(data);
        }
        state.wake_connection();
        Ok(())
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.finish(Some(&trailers))
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.finish(None)
    }

    fn reset(&mut self, _code: u32) {
        let mut state = self.state.borrow_mut();
        state.aborted = true;
        state.gone = true;
        state.wake_connection();
    }
}

#[cfg(test)]
mod tests;
