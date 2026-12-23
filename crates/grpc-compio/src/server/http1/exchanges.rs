//! What a connection knows of its exchanges as a whole: whether a request
//! is in flight, and a request body its call left unread, which the
//! connection task reads past.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use http_body::Body;
use hyper::body::Incoming;

use crate::rt;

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
    /// When reading past it gives up, if no more of it comes.
    idle: Option<Pin<Box<dyn Future<Output = ()>>>>,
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
        if inner.closing {
            return;
        }
        inner.unread = Some(body);
        inner.discarded = 0;
        inner.idle = None;
        inner.wake_connection();
    }

    /// The server is shutting down: no new call starts, and a body being
    /// read past is given up, so hyper closes the connection.
    pub(crate) fn close(&self) {
        let mut inner = self.0.borrow_mut();
        inner.closing = true;
        inner.unread = None;
        inner.idle = None;
    }

    /// Whether the server is shutting down.
    pub(crate) fn closing(&self) -> bool {
        self.0.borrow().closing
    }

    /// Reads past what has come of the unread body: at most `window` bytes
    /// of it, and while it keeps coming, a piece at least every `idle`.
    /// Wakes the task when there is something to do.
    pub(crate) fn poll_read_past(&self, cx: &mut Context<'_>, window: usize, idle: Duration) {
        let mut inner = self.0.borrow_mut();
        inner.connection = Some(cx.waker().clone());
        loop {
            let Some(body) = &mut inner.unread else {
                return;
            };
            match Pin::new(body).poll_frame(cx) {
                Poll::Pending => {}
                Poll::Ready(Some(Ok(frame))) => {
                    let len = frame.data_ref().map_or(0, Bytes::len);
                    inner.discarded += len;
                    inner.idle = None;
                    if inner.discarded > window {
                        tracing::debug!("too much request body nobody reads: connection closing");
                        inner.unread = None;
                    }
                    continue;
                }
                Poll::Ready(_) => {
                    inner.unread = None;
                    inner.idle = None;
                    continue;
                }
            }
            let timer = inner.idle.get_or_insert_with(|| Box::pin(rt::sleep(idle)));
            if timer.as_mut().poll(cx).is_ready() {
                tracing::debug!("request body nobody reads stopped coming: connection closing");
                inner.unread = None;
                inner.idle = None;
            }
            return;
        }
    }
}

#[cfg(test)]
mod tests;
