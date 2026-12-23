//! Reading a call's first request message before routing it
//! ([`Route::ReadMessage`]).
//!
//! The slot that accepted the call reads the request until its first
//! message is whole ([`FirstRead`], driven by [`read_first`]), and checks
//! it as the handler would: the service's size limit, its encodings, the
//! framing. What was read, as it arrived, then travels with the call's
//! stream ([`Primed`]) to wherever the call runs, also across slots and a
//! bridge, and the call's engine starts with it in its buffer
//! (`CallState::preload`): the handler reads the message as if nothing had
//! happened, and a compressed one isn't decompressed again.
//!
//! Flow control: the read waits for the first message as a handler waiting
//! for one does. The message's bytes are given back as they arrive, so it
//! arrives whole however large it is, and reads waiting on one connection
//! never hold its window between them while none is whole (whatever the
//! client's order of sending). Bytes that arrived past the first message
//! are held, and given back as the handler takes them, as for any call.
//! What a read holds in memory, the first message, counts on the slot's
//! budget until the call is placed: here, or handed to its owner, whose
//! budget counts it once the call starts there. On its way between slots
//! (queued at the owner, or given back by a stale one) it counts on
//! neither. The authorization policy decides before the read: a policy
//! reloaded while the call waits applies to later calls.
//!
//! [`Route::ReadMessage`]: crate::routing::Route::ReadMessage

use std::future::poll_fn;

use crate::codec::{CompressionEncoding, MessageDeframer, PREFIX_LEN};
use crate::routing::FirstMessage;
use crate::server::load::Buffered;
use crate::server::shutdown::Watch;

use super::*;

/// What a read ahead of the handler took off a call's request.
#[derive(Debug)]
pub(crate) struct ReadAhead {
    /// The request's bytes from its start, as they arrived.
    pub(crate) read: Vec<Bytes>,
    /// Of those, how many had their window given back already.
    pub(crate) released: usize,
    /// The first message, without its prefix, decompressed; empty when
    /// the request ended without one.
    pub(crate) message: Bytes,
    /// The encoding the first message was decompressed with, if it arrived
    /// compressed.
    pub(crate) encoding: Option<CompressionEncoding>,
    /// The request ended without a message.
    pub(crate) missing: bool,
    /// The request ended within what was read.
    pub(crate) ended: bool,
    /// The server that read it let the call through its authorization
    /// policy first, so it isn't checked (or audited) again when it starts
    /// there. Cleared when the call crosses a bridge: the server at the
    /// other end checks its own.
    pub(crate) authorized: bool,
}

impl ReadAhead {
    /// The first message, as a router sees it.
    pub(crate) fn first(&self) -> FirstMessage<'_> {
        FirstMessage {
            bytes: &self.message,
            missing: self.missing,
        }
    }

    /// How many bytes were read.
    pub(crate) fn len(&self) -> usize {
        self.read.iter().map(Bytes::len).sum()
    }
}

/// The first message of `ahead`, if there is one, as a router sees it.
pub(crate) fn first_of(ahead: Option<&ReadAhead>) -> Option<FirstMessage<'_>> {
    ahead.map(ReadAhead::first)
}

/// How a call's first message is checked.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadCheck {
    /// The largest message, after decompression.
    pub(crate) max_len: usize,
    /// The call's encoding (`grpc-encoding`), already checked against the
    /// service's.
    pub(crate) encoding: Option<CompressionEncoding>,
}

/// Where a read is, after some bytes arrived.
#[derive(Debug)]
pub(crate) enum Step {
    /// The message isn't whole yet.
    More,
    /// The message is whole.
    Done(ReadAhead),
    /// The message can't be read: the call fails with this status.
    Fail(Status),
}

/// Reads a call's first request message: sans-IO, fed what arrives.
#[derive(Debug)]
pub(crate) struct FirstRead {
    check: ReadCheck,
    read: Vec<Bytes>,
    len: usize,
    released: usize,
    /// Finds the message in what arrived.
    deframer: MessageDeframer,
}

impl FirstRead {
    pub(crate) fn new(check: ReadCheck) -> Self {
        let mut deframer = MessageDeframer::new(check.max_len);
        deframer.set_encoding(check.encoding);
        FirstRead {
            check,
            read: Vec::new(),
            len: 0,
            released: 0,
            deframer,
        }
    }

    /// How many bytes arrived so far.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The length of the first message, prefix included, once its prefix
    /// is here.
    pub(crate) fn next_len(&self) -> Option<usize> {
        self.deframer.next_len()
    }

    /// `data` arrived. Returns how many bytes to give the window of back
    /// now, and where the read is.
    pub(crate) fn arrived(&mut self, data: Bytes) -> (usize, Step) {
        self.len += data.len();
        self.read.push(data.clone());
        self.deframer.push(data);
        // The read waits for the first message as a handler waiting for one
        // does: that message's bytes go back as they arrive, since reads
        // holding parts of theirs could hold their connection's whole window
        // with none of them whole. What arrived past it is held, as a call
        // holds what its handler hasn't taken.
        let first = self.deframer.next_len().unwrap_or(self.len).min(self.len);
        let release = first.saturating_sub(self.released);
        self.released += release;
        let step = match self.deframer.take_message() {
            Err(status) => Step::Fail(status),
            Ok(None) => Step::More,
            Ok(Some(message)) => {
                let compressed = self.deframer.is_last_compressed();
                Step::Done(self.finish(message, compressed, false, false))
            }
        };
        (release, step)
    }

    /// The request ended: with no message, or in the middle of one.
    pub(crate) fn ended(mut self) -> Step {
        if self.deframer.buffered() > 0 {
            return Step::Fail(Status::internal(
                "the request ends in the middle of a message",
            ));
        }
        Step::Done(self.finish(Bytes::new(), false, true, true))
    }

    fn finish(
        &mut self,
        message: Bytes,
        compressed: bool,
        missing: bool,
        ended: bool,
    ) -> ReadAhead {
        ReadAhead {
            read: std::mem::take(&mut self.read),
            released: self.released,
            message,
            encoding: self.check.encoding.filter(|_| compressed),
            missing,
            ended,
            authorized: false,
        }
    }
}

/// Why a read ended without the message.
#[derive(Debug)]
pub(crate) enum Unread {
    /// The call fails with this status.
    Fail(Status),
    /// The client reset the call, or the server's shutdown cut it: nothing
    /// is sent, and dropping the stream resets it.
    Gone,
}

/// The memory a read holds, counted on its slot's budget.
pub(crate) struct ReadBudget {
    pub(crate) held: Buffered,
    pub(crate) observer: crate::service::Observer,
    pub(crate) peer: Option<std::net::SocketAddr>,
}

/// Reads `stream` until its first request message is whole, as `check`
/// says: until `until` (then it fails with `late`), until `stop` fires (the
/// server's shutdown cut its calls), or until the client resets the call.
pub(crate) async fn read_first<S: ServerStream>(
    stream: &mut S,
    check: ReadCheck,
    (until, late): (Instant, Status),
    stop: &Watch,
    mut budget: Option<ReadBudget>,
) -> Result<(ReadAhead, Option<Buffered>), Unread> {
    let mut read = Some(FirstRead::new(check));
    let mut checked = false;
    let reading = poll_fn(|cx| {
        if stop.poll_fired(cx).is_ready() {
            return Poll::Ready(Err(Unread::Gone));
        }
        loop {
            let data = match stream.poll_data(cx) {
                Poll::Pending => {
                    // Watch for a reset too: a transport that reports one only
                    // there still ends the wait.
                    if stream.poll_reset(cx).is_ready() {
                        return Poll::Ready(Err(Unread::Gone)); // coverage: unreachable (race: HTTP/2, HTTP/3 and HTTP/1.1 fail the data poll first when the client resets)
                    }
                    return Poll::Pending;
                }
                Poll::Ready(Some(Err(StreamGone))) => return Poll::Ready(Err(Unread::Gone)),
                Poll::Ready(None) => {
                    let first = read.take().expect("a read ends once");
                    return Poll::Ready(match first.ended() {
                        Step::Done(ahead) => Ok(ahead),
                        Step::Fail(status) => Err(Unread::Fail(status)),
                        Step::More => unreachable!("an ended read is done or failed"), // coverage: unreachable (an ended read is done or failed)
                    });
                }
                Poll::Ready(Some(Ok(data))) => data,
            };
            let first = read.as_mut().expect("a read ends once");
            let (release, step) = first.arrived(data);
            if release > 0 {
                stream.release_capacity(release);
            }
            if let Some(budget) = &mut budget {
                budget.held.set(first.len());
                // The message is checked against the budget once, when its
                // prefix is here and some of it is still to come.
                // One past the size limit fails as such, below.
                if !checked && let Some(next) = first.next_len() {
                    checked = true;
                    let fits_limit = next.saturating_sub(PREFIX_LEN) <= check.max_len;
                    let missing = next.saturating_sub(first.len());
                    if fits_limit && let Err(status) = budget.held.check(missing) {
                        let peer = budget.peer;
                        // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                        tracing::debug!(
                            peer = peer.map(tracing::field::display),
                            "call failed past the memory budget"
                        );
                        let event = crate::service::OverloadEvent::CallOverMemoryBudget { peer };
                        budget.observer.overload(event);
                        return Poll::Ready(Err(Unread::Fail(status)));
                    }
                }
            }
            match step {
                Step::More => {}
                Step::Done(ahead) => {
                    read = None;
                    return Poll::Ready(Ok(ahead));
                }
                Step::Fail(status) => return Poll::Ready(Err(Unread::Fail(status))),
            }
        }
    });
    let ahead = match rt::timeout_at(until, reading).await {
        Ok(result) => result,
        Err(_) => Err(Unread::Fail(late)),
    }?;
    Ok((ahead, budget.map(|budget| budget.held)))
}

/// A call's stream with what was read of it ahead of the handler, which
/// the call's engine takes when it starts ([`ServerStream::take_read_ahead`]).
/// Everything else goes to the stream as it is.
pub(crate) struct Primed<S> {
    pub(crate) inner: S,
    pub(crate) ahead: Option<ReadAhead>,
}

impl<S: ServerStream> ServerStream for Primed<S> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        self.inner.poll_data(cx)
    }

    fn release_capacity(&mut self, n: usize) {
        self.inner.release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_reset(cx)
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        self.inner.send_headers(head, end)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        self.inner.poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        self.inner.send_data(chunk)
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.inner.send_trailers(trailers)
    }

    fn send_response(
        &mut self,
        head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        self.inner.send_response(head, body, head_only)
    }

    // coverage: unreachable (`finish_body` is called only by the HTTP adapter, which a primed stream wraps, never the other way round)
    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.inner.finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        self.inner.peer_header_limit()
    }

    // coverage: unreachable (reached only by compio-sim fault sites (`reset`))
    fn reset(&mut self, code: u32) {
        self.inner.reset(code);
    }

    fn receive_window(&self) -> usize {
        self.inner.receive_window()
    }

    fn read_ahead(&self) -> Option<&ReadAhead> {
        self.ahead.as_ref()
    }

    fn read_ahead_mut(&mut self) -> Option<&mut ReadAhead> {
        self.ahead.as_mut()
    }

    fn take_read_ahead(&mut self) -> Option<ReadAhead> {
        self.ahead.take()
    }
}

impl Parcel {
    /// How many bytes were read of the call for a router, if any were.
    pub(crate) fn read_len(&self) -> Option<usize> {
        self.0.as_ref()?.stream.read_ahead().map(ReadAhead::len)
    }

    /// The call on its way, unless it was answered.
    pub(crate) fn moving_mut(&mut self) -> Option<&mut Moving> {
        self.0.as_mut()
    }

    /// The call goes on with `ahead`, what was read of it for a router.
    pub(crate) fn prime(&mut self, ahead: ReadAhead) {
        let Some(moving) = self.0.take() else {
            return; // coverage: unreachable (the caller read the parcel)
        };
        let primed = Primed {
            inner: moving.stream,
            ahead: Some(ahead),
        };
        self.0 = Some(Moving {
            stream: Box::new(primed),
            ..moving
        });
    }

    /// Answers the call with `status`: it won't run.
    pub(crate) fn refuse_with(&mut self, status: Status) {
        self.refuse(status);
    }

    /// Drops the call without an answer: its client is gone, or the
    /// server's shutdown cut it. Dropping its stream resets it.
    pub(crate) fn drop_unanswered(&mut self) {
        drop(self.0.take());
    }
}

impl SlotRouting {
    /// Runs a call that crossed a bridge here, unrouted: its path has no
    /// service, so it is answered `Unimplemented` as any such call.
    pub(crate) fn run_unrouted(&self, mut parcel: Parcel) -> Arrival {
        match parcel.0.take() {
            Some(moving) => hand_off::run(moving, None),
            None => Arrival::Gone, // coverage: unreachable (the caller read the parcel)
        }
    }
}

#[cfg(test)]
mod tests;
