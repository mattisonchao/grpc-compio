//! Relaying one call's stream between slots.
//!
//! An HTTP/2 stream is `Send`, so a call handed to its owner slot (slot
//! routing) takes its stream along. An HTTP/3 stream is not: its connection
//! belongs to the accepting slot. So the accepting slot keeps the stream and
//! the owner slot gets a [`RelayedStream`], which is `Send`: the two share a
//! [`Relay`], and a task on the accepting slot moves the request data, the
//! window releases and the response between the relay and the real stream.
//! As with HTTP/2, every frame of a moved call passes through the accepting
//! slot. It reads the request ahead of the owner by at most the stream's
//! window ([`INBOUND_LIMIT`] at least), and only as the owner gives bytes
//! back, so a handler that doesn't read holds back its client; what waits
//! in the relay counts on the accepting slot's memory budget.
//!
//! [`Relay`] is the sans-IO state machine; [`run`] drives it on the
//! accepting slot.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::{HeaderMap, Response};

use super::load::Buffered;
use super::stream::{ServerStream, StreamGone};
use crate::codec::Chunk;
use crate::rt;

/// How many response bytes may wait in the relay before the owner slot's
/// sends wait for room: about one HTTP/2 frame window.
pub(crate) const OUTBOUND_LIMIT: usize = 64 * 1024;

/// How many request bytes the accepting slot reads ahead of the owner at
/// least before it waits for the owner to give some back: the owner's call
/// engine gives bytes back as its handler takes messages (or waits for a
/// longer one), so a handler that doesn't read holds back its client.
pub(crate) const INBOUND_LIMIT: usize = 64 * 1024;

/// A response operation on its way to the real stream.
#[derive(Debug)]
pub(crate) enum Out {
    Headers(Response<()>, bool),
    Data(Chunk),
    Trailers(HeaderMap),
    /// Reset the stream with this HTTP/2 error code.
    Reset(u32),
}

impl Out {
    fn len(&self) -> usize {
        match self {
            Out::Data(chunk) => bytes::Buf::remaining(chunk),
            _ => 0,
        }
    }
}

/// How the request body ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum End {
    Done,
    Failed,
}

/// The state both sides of a relayed stream share: the request data the
/// accepting slot read, the window the owner released, and the response the
/// owner sent.
#[derive(Debug, Default)]
pub(crate) struct Relay {
    inbound: VecDeque<Bytes>,
    /// The bytes in `inbound`.
    inbound_bytes: usize,
    /// The bytes read for the owner that it hasn't given back yet.
    unreleased: usize,
    /// How many of those may be read ahead: at least [`INBOUND_LIMIT`].
    inbound_limit: usize,
    inbound_end: Option<End>,
    to_release: usize,
    outbound: VecDeque<Out>,
    outbound_bytes: usize,
    /// The peer reset the stream or the connection broke.
    gone: bool,
    /// The owner slot dropped its end: the call is over there.
    owner_done: bool,
    /// The owner reset the stream: nothing more goes out.
    reset: bool,
}

impl Relay {
    // The owner slot's side.

    /// The next piece of the request: `None` when none has arrived yet.
    pub(crate) fn take_data(&mut self) -> Option<Option<Result<Bytes, StreamGone>>> {
        if let Some(data) = self.inbound.pop_front() {
            self.inbound_bytes -= data.len();
            return Some(Some(Ok(data)));
        }
        match self.inbound_end {
            Some(End::Done) => Some(None),
            Some(End::Failed) => Some(Some(Err(StreamGone))),
            None if self.gone => Some(Some(Err(StreamGone))),
            None => None,
        }
    }

    /// The owner took `n` bytes: the accepting slot gives them back to the
    /// peer's window.
    pub(crate) fn release(&mut self, n: usize) {
        self.to_release += n;
        // What was read before the relay (for a router) and given back
        // through it makes no room past the limit.
        self.unreleased = self.unreleased.saturating_sub(n);
    }

    pub(crate) fn is_gone(&self) -> bool {
        self.gone
    }

    /// Queues a reset of the stream; later sends fail. Nothing to do once
    /// the stream is gone or reset.
    pub(crate) fn reset(&mut self, code: u32) {
        if !self.gone && !self.reset {
            self.outbound.push_back(Out::Reset(code));
            self.reset = true;
        } // coverage: unreachable (reached only by compio-sim fault sites)
    }

    /// Queues a response operation; fails once the stream is gone.
    pub(crate) fn send(&mut self, out: Out) -> Result<(), StreamGone> {
        if self.gone || self.reset {
            return Err(StreamGone);
        }
        self.outbound_bytes += out.len();
        self.outbound.push_back(out);
        Ok(())
    }

    /// Whether `len` more response bytes fit: always when nothing waits, so
    /// a message larger than the limit still goes.
    pub(crate) fn has_room(&self, len: usize) -> Result<bool, StreamGone> {
        if self.gone {
            return Err(StreamGone);
        }
        Ok(self.outbound.is_empty() || self.outbound_bytes + len <= OUTBOUND_LIMIT)
    }

    pub(crate) fn owner_dropped(&mut self) {
        self.owner_done = true;
    }

    // The accepting slot's side.

    /// Whether to read more of the request for the owner.
    pub(crate) fn wants_data(&self) -> bool {
        let room = self.unreleased < self.inbound_limit.max(INBOUND_LIMIT);
        self.inbound_end.is_none() && !self.owner_done && !self.gone && room
    }

    /// Lets up to `limit` bytes (never less than [`INBOUND_LIMIT`]) be read
    /// ahead of the owner: the window of the stream relayed.
    pub(crate) fn set_inbound_limit(&mut self, limit: usize) {
        self.inbound_limit = limit;
    }

    /// The request bytes waiting for the owner to take them.
    pub(crate) fn queued(&self) -> usize {
        self.inbound_bytes
    }

    pub(crate) fn push_data(&mut self, data: Bytes) {
        if !self.owner_done {
            self.inbound_bytes += data.len();
            self.unreleased += data.len();
            self.inbound.push_back(data);
        }
    }

    pub(crate) fn push_end(&mut self, end: End) {
        self.inbound_end.get_or_insert(end);
    }

    /// The bytes the owner released since the last call.
    pub(crate) fn take_release(&mut self) -> usize {
        std::mem::take(&mut self.to_release)
    }

    /// The next response operation, without taking it.
    pub(crate) fn peek_out(&self) -> Option<&Out> {
        self.outbound.front()
    }

    pub(crate) fn pop_out(&mut self) -> Option<Out> {
        let out = self.outbound.pop_front()?;
        self.outbound_bytes -= out.len();
        Some(out)
    }

    pub(crate) fn set_gone(&mut self) {
        self.gone = true;
        self.outbound.clear();
        self.outbound_bytes = 0;
    }

    /// The relay has nothing left to do: the owner is done and everything it
    /// sent has gone to the real stream (or the stream is gone).
    pub(crate) fn finished(&self) -> bool {
        self.owner_done && (self.outbound.is_empty() || self.gone)
    }
}

#[derive(Default)]
struct Shared {
    relay: Relay,
    /// The owner slot's call task, waiting for data, room or the end:
    /// woken from the accepting slot, so through [`rt::RemoteWaker`].
    owner: Option<Waker>,
    /// The relay task on the accepting slot: woken from the owner slot,
    /// so through [`rt::RemoteWaker`].
    relayer: Option<Waker>,
}

/// One side's handle on the shared relay.
#[derive(Clone, Default)]
struct Handle(Arc<Mutex<Shared>>);

impl Handle {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The stream a moved call gets on its owner slot, and the waker it gives
/// the relay task to wake it with. `Send`.
pub(crate) struct RelayedStream(Handle, Option<rt::RemoteWaker>);

/// The accepting slot's end, which [`run`] drives.
pub(crate) struct RelayEnd(Handle);

/// The waker of `cx`'s task for the other slot to wake: through the wake
/// gate, so a wake from that slot's thread never waits for this one, and
/// is safe as this slot's runtime ends or while that thread panics. Kept
/// in `kept` while the task stays the same.
fn remote(kept: &mut Option<rt::RemoteWaker>, cx: &Context<'_>) -> Waker {
    rt::RemoteWaker::store(kept, cx.waker());
    kept.as_ref().expect("stored just above").waker().clone()
}

/// A new relay: the owner slot's stream, and the accepting slot's end.
pub(crate) fn pair() -> (RelayedStream, RelayEnd) {
    let handle = Handle::default();
    (RelayedStream(handle.clone(), None), RelayEnd(handle))
}

impl RelayedStream {
    /// Changes the relay with `f`, then wakes the relay task.
    fn change<T>(&mut self, f: impl FnOnce(&mut Relay) -> T) -> T {
        let mut shared = self.0.lock();
        let out = f(&mut shared.relay);
        let relayer = shared.relayer.take();
        drop(shared);
        if let Some(relayer) = relayer {
            relayer.wake();
        }
        out
    }
}

impl ServerStream for RelayedStream {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let mut shared = self.0.lock();
        match shared.relay.take_data() {
            Some(data) => Poll::Ready(data),
            None => {
                shared.owner = Some(remote(&mut self.1, cx));
                Poll::Pending
            }
        }
    }

    fn release_capacity(&mut self, n: usize) {
        self.change(|relay| relay.release(n));
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut shared = self.0.lock();
        if shared.relay.is_gone() {
            return Poll::Ready(());
        }
        shared.owner = Some(remote(&mut self.1, cx));
        Poll::Pending
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        self.change(|relay| relay.send(Out::Headers(head, end)))
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        let mut shared = self.0.lock();
        match shared.relay.has_room(len) {
            Err(gone) => Poll::Ready(Err(gone)),
            Ok(true) => Poll::Ready(Ok(())),
            Ok(false) => {
                shared.owner = Some(remote(&mut self.1, cx));
                Poll::Pending
            }
        }
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        self.change(|relay| relay.send(Out::Data(chunk)))
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.change(|relay| relay.send(Out::Trailers(trailers)))
    }

    fn reset(&mut self, code: u32) {
        // The accepting slot resets the real stream; a stream already gone
        // needs no reset.
        self.change(|relay| relay.reset(code));
    }
}

impl Drop for RelayedStream {
    fn drop(&mut self) {
        self.change(Relay::owner_dropped);
    }
}

/// Moves a relayed call between the relay and `stream` on the accepting
/// slot, until the owner slot is done with it and its response has gone
/// out, or the stream is gone. Dropping `stream` then ends it (a reset, if
/// the response didn't end).
pub(crate) async fn run<S: ServerStream>(end: RelayEnd, mut stream: S, mut held: Option<Buffered>) {
    let handle = end.0;
    // As much as the stream's own window is read ahead of the owner.
    handle
        .lock()
        .relay
        .set_inbound_limit(stream.receive_window());
    let mut wakes = None;
    poll_fn(|cx| {
        let mut shared = handle.lock();
        shared.relayer = Some(remote(&mut wakes, cx));
        let mut wake_owner = false;
        let finished = step(&mut shared.relay, &mut stream, cx, &mut wake_owner);
        // What waits for the owner counts on this slot's budget.
        if let Some(held) = &mut held {
            held.set(shared.relay.queued());
        }
        let owner = if wake_owner || finished {
            shared.owner.take()
        } else {
            None
        };
        drop(shared);
        if let Some(owner) = owner {
            owner.wake();
        }
        if finished {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

/// One pass of the relay over the real stream; true once it has finished.
fn step<S: ServerStream>(
    relay: &mut Relay,
    stream: &mut S,
    cx: &mut Context<'_>,
    wake_owner: &mut bool,
) -> bool {
    while relay.wants_data() {
        match stream.poll_data(cx) {
            Poll::Ready(Some(Ok(data))) => relay.push_data(data),
            Poll::Ready(Some(Err(StreamGone))) => relay.push_end(End::Failed),
            Poll::Ready(None) => relay.push_end(End::Done),
            Poll::Pending => break,
        }
        *wake_owner = true;
    }
    let released = relay.take_release();
    if released > 0 {
        stream.release_capacity(released);
    }
    while let Some(next) = relay.peek_out() {
        if let Out::Data(chunk) = next {
            let len = bytes::Buf::remaining(chunk);
            match stream.poll_capacity(cx, len) {
                Poll::Pending => break,
                Poll::Ready(Err(StreamGone)) => {
                    relay.set_gone();
                    *wake_owner = true;
                    break;
                }
                Poll::Ready(Ok(())) => {}
            }
        }
        let sent = match relay.pop_out() {
            Some(Out::Headers(head, end)) => stream.send_headers(head, end),
            Some(Out::Data(chunk)) => stream.send_data(chunk),
            Some(Out::Trailers(trailers)) => stream.send_trailers(trailers),
            Some(Out::Reset(code)) => {
                stream.reset(code);
                // Nothing more goes out on a reset stream.
                Err(StreamGone)
            }
            None => Ok(()), // coverage: unreachable (`pop_out` follows a `peek_out` that saw an item)
        };
        *wake_owner = true;
        if sent.is_err() {
            relay.set_gone();
            break;
        }
    }
    if !relay.is_gone() && stream.poll_reset(cx).is_ready() {
        relay.set_gone();
        *wake_owner = true;
    }
    relay.finished()
}

#[cfg(test)]
mod tests;
