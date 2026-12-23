//! What a connection knows of its exchanges as a whole: whether a request
//! is in flight, and a request body its call left unread, which the
//! connection task reads past.

use std::cell::RefCell;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http_body::Body;
use hyper::body::Incoming;

/// A connection's exchanges, shared by its task and each exchange.
#[derive(Clone, Default)]
pub(crate) struct Exchanges(Rc<RefCell<Inner>>);

#[derive(Default)]
struct Inner {
    /// The server is shutting down: no new call starts.
    closing: bool,
    /// Requests whose response isn't all with hyper yet: one at a time,
    /// as hyper serves them.
    in_flight: usize,
    /// A request body its call left unread.
    unread: Option<Incoming>,
    /// How much of it was read past.
    discarded: usize,
    /// The connection task, waiting for a body to read past or for the
    /// request in flight to end.
    connection: Option<Waker>,
}

impl Inner {
    fn wake_connection(&mut self) {
        if let Some(waker) = self.connection.take() {
            waker.wake();
        }
    }
}

/// A request in flight, until dropped.
pub(crate) struct Flight(Exchanges);

impl Drop for Flight {
    fn drop(&mut self) {
        let mut inner = (self.0).0.borrow_mut();
        inner.in_flight -= 1;
        inner.wake_connection();
    }
}

impl Exchanges {
    /// A request is in flight until the flight is dropped.
    pub(crate) fn start(&self) -> Flight {
        self.0.borrow_mut().in_flight += 1;
        Flight(self.clone())
    }

    /// Whether a request is in flight.
    pub(crate) fn in_flight(&self) -> bool {
        self.0.borrow().in_flight > 0
    }

    /// Takes `body` to read past.
    pub(crate) fn read_past(&self, body: Incoming) {
        let mut inner = self.0.borrow_mut();
        inner.unread = Some(body);
        inner.discarded = 0;
        inner.wake_connection();
    }

    /// The server is shutting down: no new call starts.
    pub(crate) fn close(&self) {
        self.0.borrow_mut().closing = true;
    }

    /// Whether the server is shutting down.
    pub(crate) fn closing(&self) -> bool {
        self.0.borrow().closing
    }

    /// Reads past what has come of the unread body, at most `window` bytes
    /// of it. Wakes the task when there is something to do.
    pub(crate) fn poll_read_past(&self, cx: &mut Context<'_>, window: usize) {
        let mut inner = self.0.borrow_mut();
        inner.connection = Some(cx.waker().clone());
        loop {
            let Some(body) = &mut inner.unread else {
                return;
            };
            match Pin::new(body).poll_frame(cx) {
                Poll::Pending => return,
                Poll::Ready(Some(Ok(frame))) => {
                    let len = frame.data_ref().map_or(0, Bytes::len);
                    inner.discarded += len;
                    if inner.discarded > window {
                        tracing::debug!("too much request body nobody reads: connection closing");
                        inner.unread = None;
                    }
                }
                Poll::Ready(_) => inner.unread = None,
            }
        }
    }
}

#[cfg(test)]
mod tests;
