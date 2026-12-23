//! Accepts on compio-quic, polled only once they can have changed.
//!
//! compio-quic (0.8) parks the caller of an accept that finds nothing (a
//! connection's next stream, an endpoint's next connection) by pushing a
//! clone of its waker onto a queue, on every such poll, and empties the
//! queue only when a stream or connection arrives. A task that polls an
//! accept each time it wakes for something else grows the queue with each
//! wake. h3 polls a connection's unidirectional accept whenever the
//! connection's task wakes, and the peer opens its unidirectional streams
//! only at the start, so on a long-lived connection that queue grew by a
//! waker per call, on the server and on the client. The server's endpoint
//! accept shares its task with HTTP/2 and grew with every HTTP/2 wake.
//!
//! [`AcceptGate`] polls the accept with a waker of its own, and polls it
//! again only once compio-quic has fired that waker; until then a poll only
//! records the task to wake. compio-quic then holds at most one of the
//! gate's wakers at a time. [`GatedConnection`] is a connection with its
//! accepts gated, for h3.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

use bytes::Buf;
use compio::quic::Connection;
use compio::quic::h3::error::Code;
use compio::quic::h3::quic::{self, ConnectionErrorIncoming, StreamErrorIncoming};

/// One accept, polled again only after compio-quic has woken it.
#[derive(Default)]
pub(crate) struct AcceptGate {
    waker: Arc<GateWaker>,
    /// The last poll was pending: compio-quic holds the gate's waker, and
    /// polling again before it fires would queue another.
    waiting: bool,
}

/// The waker the gate hands to compio-quic: it notes the wake and passes it
/// on to the task.
//
// Atomics and a lock in per-slot code: a `Waker` must be `Send + Sync`, so
// what it reaches must be too. Both are uncontended (one slot polls and
// wakes the gate).
#[derive(Default)]
struct GateWaker {
    woken: AtomicBool,
    task: Mutex<Option<Waker>>,
}

impl Wake for GateWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.wake();
        }
    }
}

impl AcceptGate {
    /// Polls `accept` with the gate's waker if it hasn't been polled yet,
    /// was ready last time, or has been woken since; otherwise only notes
    /// `cx`'s task, to wake when compio-quic does.
    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        accept: impl FnOnce(&mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        {
            // Noted first, so a wake that comes before this poll ends
            // reaches the task.
            let mut task = self
                .waker
                .task
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !task.as_ref().is_some_and(|task| task.will_wake(cx.waker())) {
                *task = Some(cx.waker().clone());
            }
        }
        let woken = self.waker.woken.swap(false, Ordering::AcqRel);
        if self.waiting && !woken {
            return Poll::Pending;
        }
        let waker = Waker::from(self.waker.clone());
        let polled = accept(&mut Context::from_waker(&waker));
        self.waiting = polled.is_pending();
        polled
    }

    /// How many of the gate's wakers others (compio-quic) hold.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        Arc::strong_count(&self.waker) - 1
    }
}

/// A compio-quic connection for h3 with its accepts gated: it otherwise
/// does what compio-quic's own h3 glue does.
pub(crate) struct GatedConnection {
    connection: Connection,
    recv: AcceptGate,
    bidi: AcceptGate,
}

impl GatedConnection {
    pub(crate) fn new(connection: Connection) -> Self {
        GatedConnection {
            connection,
            recv: AcceptGate::default(),
            bidi: AcceptGate::default(),
        }
    }
}

impl<B: Buf> quic::OpenStreams<B> for GatedConnection {
    type BidiStream = compio::quic::h3::BidiStream<B>;
    type SendStream = compio::quic::h3::SendStream<B>;

    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        quic::OpenStreams::<B>::poll_open_bidi(&mut self.connection, cx)
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        quic::OpenStreams::<B>::poll_open_send(&mut self.connection, cx)
    }

    fn close(&mut self, code: Code, reason: &[u8]) {
        quic::OpenStreams::<B>::close(&mut self.connection, code, reason);
    }
}

impl<B: Buf> quic::Connection<B> for GatedConnection {
    type RecvStream = compio::quic::RecvStream;
    type OpenStreams = compio::quic::h3::OpenStreams;

    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>> {
        let connection = &mut self.connection;
        self.recv.poll(cx, |cx| {
            quic::Connection::<B>::poll_accept_recv(connection, cx)
        })
    }

    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>> {
        let connection = &mut self.connection;
        self.bidi.poll(cx, |cx| {
            quic::Connection::<B>::poll_accept_bidi(connection, cx)
        })
    }

    fn opener(&self) -> Self::OpenStreams {
        quic::Connection::<B>::opener(&self.connection)
    }
}

#[cfg(test)]
pub(crate) mod tests;
