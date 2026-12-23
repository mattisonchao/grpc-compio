//! One request and its response on an HTTP/1.1 connection, between hyper
//! and the call's stream ([`H1ServerStream`]).
//!
//! hyper owns the connection. It hands over the request body
//! ([`Incoming`]), which the call reads as it goes, and waits on a
//! [`ResponseFuture`] for the head, then pulls the body from an [`H1Body`].
//! Both sides are on one slot and never hold a borrow across an `.await`.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes};
use http::header::{CONNECTION, CONTENT_LENGTH, TRANSFER_ENCODING};
use http::{HeaderMap, HeaderValue, Method, Response};
use http_body::{Body, Frame, SizeHint};
use hyper::body::Incoming;

use crate::codec::Chunk;
use crate::server::adapter::has_no_body;
use crate::server::stream::{ServerStream, StreamGone};

/// How much response may wait for hyper before the call's sends wait.
const MAX_QUEUED_RESPONSE: usize = 64 * 1024;

/// Why hyper gets no response, or not the rest of one: the call reset its
/// stream. HTTP/1.1 has no stream resets, so the connection closes.
#[derive(Debug, thiserror::Error)]
#[error("the call reset its stream")]
pub(crate) struct Aborted;

#[derive(Default)]
struct State {
    /// The connection broke, the client went away, or hyper dropped the
    /// response before its end.
    gone: bool,
    /// The call's task, waiting for request body, room or a reset.
    call: Option<Waker>,

    /// The response head, until hyper takes it.
    head: Option<Response<()>>,
    head_sent: bool,
    /// The body's length, when it is known as the head goes out.
    length: Option<u64>,
    /// Whether the response has a body on the wire: not for a `HEAD`
    /// request, nor for a status without one.
    has_body: bool,
    out: VecDeque<Bytes>,
    queued: usize,
    /// The response is complete.
    finished: bool,
    /// The call reset its stream.
    aborted: bool,
    /// hyper's task, waiting for the head or the body.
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
        if bytes.is_empty() || !self.has_body {
            return;
        }
        self.queued += bytes.len();
        self.out.push_back(bytes);
    }

    /// hyper takes no more of the response: unless it had all it needed,
    /// the call sees the client gone.
    fn lost(&mut self) {
        let complete = self.head_sent && (!self.has_body || self.finished && self.out.is_empty());
        if !complete {
            self.gone = true;
            self.wake_call();
        }
    }

    /// Queues `head` for hyper. Framing is hyper's to say, from the body
    /// it gets, so the head's own framing headers go.
    fn start_response(&mut self, mut head: Response<()>, head_only: bool) {
        let headers = head.headers_mut();
        headers.remove(CONTENT_LENGTH);
        headers.remove(TRANSFER_ENCODING);
        headers.remove(CONNECTION);
        self.has_body = !head_only && !has_no_body(head.status());
        self.head = Some(head);
        self.head_sent = true;
        self.wake_connection();
    }
}

/// hyper's end of an exchange: the response head, once the call sends it.
pub(crate) struct ResponseFuture(Rc<RefCell<State>>);

/// The response body hyper writes.
pub(crate) struct H1Body(Rc<RefCell<State>>);

/// The call's end of an exchange: the [`ServerStream`] of a call over
/// HTTP/1.1.
pub(crate) struct H1ServerStream {
    state: Rc<RefCell<State>>,
    /// The request body, until it ends.
    body: Option<Incoming>,
    /// Where a body the call leaves unread goes.
    leftover: Leftover,
    /// The request was `HEAD`: the response is its head alone.
    head_only: bool,
}

/// A new exchange for a request with `method` and `body`; what the call
/// leaves of the body goes to `leftover`.
pub(crate) fn pair(
    method: &Method,
    body: Incoming,
    leftover: &Leftover,
) -> (ResponseFuture, H1ServerStream) {
    let state = Rc::new(RefCell::new(State::default()));
    let stream = H1ServerStream {
        state: state.clone(),
        body: Some(body),
        leftover: leftover.clone(),
        head_only: method == Method::HEAD,
    };
    (ResponseFuture(state), stream)
}

/// A request body its call left unread: the connection task reads past it,
/// so that the next request can be read, up to a window; past that, it
/// gives up and hyper closes the connection.
#[derive(Clone, Default)]
pub(crate) struct Leftover(Rc<RefCell<Unread>>);

#[derive(Default)]
struct Unread {
    body: Option<Incoming>,
    /// How much of it was read past.
    discarded: usize,
    /// The connection task, waiting for a body to read past.
    connection: Option<Waker>,
}

impl Leftover {
    /// Takes `body` to read past.
    fn put(&self, body: Incoming) {
        let mut unread = self.0.borrow_mut();
        unread.body = Some(body);
        unread.discarded = 0;
        if let Some(waker) = unread.connection.take() {
            waker.wake();
        }
    }

    /// Reads past what has come of the body, at most `window` bytes of it.
    pub(crate) fn poll_read_past(&self, cx: &mut Context<'_>, window: usize) {
        let mut unread = self.0.borrow_mut();
        loop {
            let Some(body) = &mut unread.body else {
                unread.connection = Some(cx.waker().clone());
                return;
            };
            match Pin::new(body).poll_frame(cx) {
                Poll::Pending => return,
                Poll::Ready(Some(Ok(frame))) => {
                    let len = frame.data_ref().map_or(0, Bytes::len);
                    unread.discarded += len;
                    if unread.discarded > window {
                        tracing::debug!("too much request body nobody reads: connection closing");
                        unread.body = None;
                    }
                }
                Poll::Ready(_) => unread.body = None,
            }
        }
    }
}

impl Future for ResponseFuture {
    type Output = Result<Response<H1Body>, Aborted>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.0.borrow_mut();
        if let Some(head) = state.head.take() {
            return Poll::Ready(Ok(head.map(|()| H1Body(self.0.clone()))));
        }
        if state.aborted || state.gone {
            return Poll::Ready(Err(Aborted));
        }
        state.connection = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for ResponseFuture {
    fn drop(&mut self) {
        let mut state = self.0.borrow_mut();
        // Dropped before hyper took the head: the connection is gone.
        if !state.head_sent || state.head.is_some() {
            state.head_sent = false;
            state.lost();
        }
    }
}

impl Body for H1Body {
    type Data = Bytes;
    type Error = Aborted;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Aborted>>> {
        let mut state = self.0.borrow_mut();
        if state.aborted {
            return Poll::Ready(Some(Err(Aborted)));
        }
        if let Some(data) = state.out.pop_front() {
            state.queued -= data.len();
            state.wake_call();
            return Poll::Ready(Some(Ok(Frame::data(data))));
        }
        if state.finished {
            return Poll::Ready(None);
        }
        state.connection = Some(cx.waker().clone());
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        let state = self.0.borrow();
        state.finished && state.out.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        match self.0.borrow().length {
            Some(length) => SizeHint::with_exact(length),
            None => SizeHint::default(),
        }
    }
}

impl Drop for H1Body {
    fn drop(&mut self) {
        self.0.borrow_mut().lost();
    }
}

impl H1ServerStream {
    /// Ends the response. Trailers aren't sent: grpc-web's travel in the
    /// body, and nothing else answers over HTTP/1.1 with trailers.
    fn finish(&mut self) -> Result<(), StreamGone> {
        let mut state = self.state.borrow_mut();
        if state.gone || state.finished || !state.head_sent {
            return Err(StreamGone);
        }
        state.finished = true;
        state.wake_connection();
        Ok(())
    }
}

impl ServerStream for H1ServerStream {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        loop {
            let Some(body) = &mut self.body else {
                return Poll::Ready(None);
            };
            let frame = match Pin::new(body).poll_frame(cx) {
                Poll::Ready(frame) => frame,
                Poll::Pending => {
                    let mut state = self.state.borrow_mut();
                    if state.gone {
                        return Poll::Ready(Some(Err(StreamGone)));
                    }
                    state.call = Some(cx.waker().clone());
                    return Poll::Pending;
                }
            };
            match frame {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) if !data.is_empty() => return Poll::Ready(Some(Ok(data))),
                    // Empty data, and request trailers, are dropped.
                    Ok(_) | Err(_) => {}
                },
                Some(Err(error)) => {
                    tracing::debug!(%error, "HTTP/1.1 request body failed");
                    self.body = None;
                    return Poll::Ready(Some(Err(StreamGone)));
                }
                None => {
                    self.body = None;
                    return Poll::Ready(None);
                }
            }
        }
    }

    /// hyper reads the body as the call asks for it: there is no window to
    /// give back.
    fn release_capacity(&mut self, _n: usize) {}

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
        if end {
            state.length = Some(0);
            state.finished = true;
        }
        state.start_response(head, self.head_only);
        Ok(())
    }

    /// The body is known, so hyper frames it by its length.
    fn send_response(
        &mut self,
        head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        let mut state = self.state.borrow_mut();
        if state.gone || state.head_sent {
            return Err(StreamGone);
        }
        let head_only = head_only || self.head_only;
        // hyper says the length of a body it writes; for a `HEAD` it writes
        // none, so the head says it: the body's, or the one the adapter gave
        // with an empty body.
        let length = match (body.is_empty(), head.headers().get(CONTENT_LENGTH)) {
            (true, Some(declared)) => declared.clone(),
            _ => HeaderValue::from(body.len()),
        };
        let says_length = head_only && !has_no_body(head.status());
        state.length = Some(body.len() as u64);
        state.finished = true;
        state.start_response(head, head_only);
        if says_length {
            let head = state.head.as_mut().expect("the head was just queued");
            head.headers_mut().insert(CONTENT_LENGTH, length);
        }
        state.push_out(body);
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
        let mut state = self.state.borrow_mut();
        if state.gone || state.finished || !state.head_sent {
            return Err(StreamGone);
        }
        let len = chunk.remaining();
        state.push_out(chunk.copy_to_bytes(len));
        state.wake_connection();
        Ok(())
    }

    fn send_trailers(&mut self, _trailers: HeaderMap) -> Result<(), StreamGone> {
        self.finish()
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.finish()
    }

    fn reset(&mut self, _code: u32) {
        let mut state = self.state.borrow_mut();
        state.aborted = true;
        state.gone = true;
        state.wake_connection();
    }
}

impl Drop for H1ServerStream {
    /// A call that ends without finishing its response leaves it as a
    /// reset does: hyper closes the connection rather than wait. What it
    /// left of the request body is read past.
    fn drop(&mut self) {
        let mut state = self.state.borrow_mut();
        if !state.finished {
            state.aborted = true;
            state.wake_connection();
        }
        if let Some(body) = self.body.take() {
            self.leftover.put(body);
        }
    }
}

#[cfg(test)]
mod tests;
