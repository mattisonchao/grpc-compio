//! The engine of one server call: request bytes in, the handler's messages
//! out, and the end of the call.
//!
//! The call task is the only code that polls the transport, so every
//! transport wakeup lands on it. The handler's `Requests` and `Responses`
//! reach the [`CallState`] through a `RefCell` from inside the handler's
//! future, which the call task polls; no borrow lives across an await.
//!
//! Flow control: request frames are read as soon as they arrive (the
//! transport never sits on unread frames), but their HTTP/2 window is given
//! back only as the handler takes messages, so a handler that stops reading
//! stalls its own stream after one window and never the connection. While
//! the handler waits for a message that is still arriving, the window of
//! that message's bytes is given back too, or a message larger than the
//! window could never arrive.
//!
//! Memory: the bytes read and not yet taken count on the slot's memory
//! budget, if it has one (see [`LoadShed::max_buffered_bytes`]). Each
//! request message is checked once, when its prefix is here and some of it
//! is still to come; one that doesn't fit fails the call, and the call's
//! bytes are dropped at once.
//!
//! [`LoadShed::max_buffered_bytes`]: crate::server::LoadShed::max_buffered_bytes

use std::cell::RefCell;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Instant;

use bytes::Bytes;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::codec::compression::compress;
use crate::codec::{CompressionEncoding, MessageDeframer, Outbox, PREFIX_LEN, ToSend};
use crate::metadata::MetadataMap;
use crate::server::Shield;
use crate::server::load::Buffered;
use crate::server::shutdown::Watch;
use crate::server::stream::ServerStream;
use crate::service::{HANDLER_PANICKED, Hooks, ObservedCall, Observer, OverloadEvent};
use crate::trace::{CallTrace, MessageSize};
use crate::transport::header_limits;
use crate::{Code, Status};

/// The status of a call the server cancelled when its shutdown's grace
/// passed.
pub(super) const SHUTDOWN_CANCELLED: &str = "the server shut down";

/// How a call ended.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// With this status: the handler's, or that of a failed read or send.
    Done(Status),
    /// With this status, of a send that found the client gone, while the
    /// handler still runs (ended as `Done`).
    Lost(Status),
    /// The deadline passed first.
    Expired,
    /// The client reset the stream or the connection broke: nothing can be
    /// sent any more.
    Gone,
    /// The server cancelled it: its shutdown's grace passed. Nothing more
    /// is sent; dropping the stream resets it (CANCEL).
    Cancelled,
    /// The handler panicked, with this payload. The call is answered
    /// `Unknown` before the server decides what to do with the panic.
    Panicked(Box<dyn std::any::Any + Send>),
}

/// The request side.
struct Inbound {
    deframer: MessageDeframer,
    /// The client ended the request.
    ended: bool,
    /// Bytes read whose window has not been given back.
    held: usize,
    /// The handler waiting for a message.
    reader: Option<Waker>,
    /// What the bytes buffered count against, if the slot has a budget.
    budget: Option<Budget>,
    /// Why the call failed past the budget: every read fails with it.
    over_budget: Option<Status>,
}

/// A call's share of its slot's memory budget.
pub(crate) struct Budget {
    held: Buffered,
    /// The message at the front of the buffer was checked.
    checked: bool,
    /// Hears that the call failed past the budget.
    observer: Observer,
    peer: Option<SocketAddr>,
}

impl Budget {
    /// Counts a call's bytes in `held`; `observer` hears if the call, from
    /// `peer`, fails past the budget.
    pub(crate) fn new(held: Buffered, observer: Observer, peer: Option<SocketAddr>) -> Self {
        Budget {
            held,
            checked: false,
            observer,
            peer,
        }
    }
}

impl Inbound {
    /// Counts the bytes buffered on the slot, and checks the message at the
    /// front against the budget, once, when its prefix is here. `Err` when
    /// it doesn't fit.
    fn account(&mut self) -> Result<(), Status> {
        let Some(budget) = &mut self.budget else {
            return Ok(());
        };
        let buffered = self.deframer.buffered();
        budget.held.set(buffered);
        if budget.checked {
            return Ok(());
        }
        let Some(next) = self.deframer.next_len() else {
            return Ok(());
        };
        budget.checked = true;
        // The deframer refuses a message past its length limit itself.
        if next.saturating_sub(PREFIX_LEN) > self.deframer.max_len() {
            return Ok(());
        }
        let checked = budget.held.check(next.saturating_sub(buffered));
        if checked.is_err() {
            let peer = budget.peer;
            tracing::debug!(
                peer = peer.map(tracing::field::display),
                "call failed past the memory budget"
            );
            let event = OverloadEvent::CallOverMemoryBudget { peer };
            budget.observer.overload(event);
        }
        checked
    }

    /// The handler took a message: what is left counts, and the next
    /// message is checked in turn.
    fn took(&mut self) {
        if let Some(budget) = &mut self.budget {
            budget.held.set(self.deframer.buffered());
            budget.checked = false;
        }
    }

    /// Drops what is buffered and stops counting it.
    fn release(&mut self) {
        self.deframer.clear();
        self.budget = None;
    }

    /// How many held bytes to give back now: all but what is buffered, and
    /// while the handler `waits`, also the part of the buffer that belongs
    /// to the message it waits for.
    fn returnable(&self, waits: bool) -> usize {
        let buffered = self.deframer.buffered();
        let keep = if waits {
            self.deframer
                .next_len()
                .map_or(0, |next| buffered.saturating_sub(next))
        } else {
            buffered
        };
        self.held.saturating_sub(keep)
    }
}

/// Where the response headers are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Head {
    /// Not sent; they go with the first message, or become Trailers-Only.
    Pending,
    /// Not sent, but the handler wants them out before any message.
    Wanted,
    Sent,
    /// Too big for what the client takes: never sent, and the call ends
    /// Trailers-Only.
    Refused,
}

/// The response side.
struct Outbound {
    head: Head,
    content_type: HeaderValue,
    /// The handler's metadata for the response headers.
    metadata: HeaderMap,
    /// The handler's messages, framed, until the transport takes them.
    outbox: Outbox,
    /// The handler waiting for room in the outbox.
    sender: Option<Waker>,
}

/// One call's state, owned by its task.
pub(crate) struct CallState<S: ServerStream> {
    /// The call's stream; dropped once a shielded handler runs on alone,
    /// as the end of the call's task drops it otherwise (see
    /// [`stream`](Self::stream)).
    stream: Option<S>,
    inbound: Inbound,
    outbound: Outbound,
    /// The call ended: reads fail and sends are dropped.
    finished: bool,
    /// The first failure of a read or a send; it becomes the call's status.
    failed: Option<Status>,
    /// A send found the client gone.
    lost: bool,
    /// Why the handler of a shielded call runs on alone: its reads and sends
    /// fail with it.
    left: Option<Status>,
    observed: Option<ObservedCall>,
    trace: Option<CallTrace>,
    /// The hooks that interceptors attached to the call.
    hooks: Hooks,
    /// The response-header hooks ran.
    headers_hooked: bool,
    /// The status the call ended with, for a hook attached after.
    ended: Option<Status>,
    /// compio-sim's faults for the request messages (`rt::sim::fault`).
    #[cfg(compio_sim)]
    faults: Option<crate::rt::sim::fault::MessageFaults>,
}

pin_project_lite::pin_project! {
    /// Runs `handler` for the call in `state` until the call ends, polling in
    /// turn the request frames, a reset, the deadline, the handler and the
    /// outgoing messages.
    ///
    /// The call of a shielded service (`shield`) ends for its client as any
    /// other, when the client is gone or the deadline passes, but its
    /// handler runs on: alone, polled by itself until it ends or the
    /// shutdown's grace passes, with its token fired.
    ///
    /// A struct rather than an `async fn`: an `async fn` keeps the space of
    /// its arguments in every state, so the handler would be stored twice,
    /// and the call's task is moved several times when it is spawned (#256).
    pub(crate) struct Drive<S, D, H>
    where
        S: ServerStream,
    {
        state: Rc<RefCell<CallState<S>>>,
        cancel: Watch,
        shield: Option<Shield>,
        // The deadline and the handler are dropped (`None`) as soon as the
        // call ends, as an `async fn` would drop them.
        #[pin]
        deadline: Option<D>,
        #[pin]
        handler: Option<H>,
    }
}

/// A [`Drive`] for `handler`, which runs the call in `state` until its
/// deadline, the server's shutdown (`cancel`) or its end; with a `shield`,
/// the handler runs on past the deadline and its client.
pub(crate) fn drive<S: ServerStream, H>(
    state: Rc<RefCell<CallState<S>>>,
    deadline: Option<Instant>,
    (cancel, shield): (Watch, Option<Shield>),
    handler: H,
) -> Drive<S, impl Future<Output = ()>, H> {
    Drive {
        state,
        cancel,
        shield,
        deadline: deadline.map(crate::rt::sleep_until),
        handler: Some(handler),
    }
}

impl<S, D, H> Future for Drive<S, D, H>
where
    S: ServerStream,
    D: Future<Output = ()>,
    H: Future<Output = Status>,
{
    type Output = Outcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome> {
        let mut this = self.project();
        let Some(mut handler) = this.handler.as_mut().as_pin_mut() else {
            panic!("a call's Drive polled after it ended"); // coverage: unreachable (a task is never polled after it ended)
        };
        let outcome = loop {
            // The server's shutdown outranks everything else.
            if this.cancel.poll_fired(cx).is_ready() {
                break Outcome::Cancelled;
            }
            if let Some(shield) = this.shield.as_ref()
                && shield.caller.is_gone()
            {
                break ready!(alone(cx, &**this.state, handler.as_mut()));
            }
            let outcome = ready!(step(
                cx,
                &**this.state,
                this.deadline.as_mut().as_pin_mut(),
                handler.as_mut()
            ));
            match (this.shield.as_ref(), outcome) {
                (Some(shield), outcome @ (Outcome::Gone | Outcome::Expired | Outcome::Lost(_))) => {
                    // The call ends for the client as it would; the
                    // handler runs on, and hears of it.
                    tracing::debug!(?outcome, "the caller is gone: the shielded handler runs on");
                    this.state.borrow_mut().leave(outcome);
                    shield.caller.fire();
                    this.deadline.set(None);
                }
                (_, outcome) => break outcome,
            }
        };
        this.handler.set(None);
        this.deadline.set(None);
        Poll::Ready(outcome)
    }
}

/// Polls the handler of a shielded call whose caller is gone, alone. It has
/// nobody to answer, so its end is logged, the only record of it: an error
/// of its own as one, and an end that only met the missing caller (its
/// reply, read or send failing as the caller had gone) as an end.
fn alone<S: ServerStream>(
    cx: &mut Context<'_>,
    state: &RefCell<CallState<S>>,
    handler: Pin<&mut impl Future<Output = Status>>,
) -> Poll<Outcome> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| handler.poll(cx))) {
        Ok(Poll::Pending) => Poll::Pending,
        Ok(Poll::Ready(status)) => {
            if status.code() == Code::Ok || state.borrow().is_left(&status) {
                tracing::debug!("a shielded handler ended after its caller had gone");
            } else {
                tracing::debug!(
                    code = ?status.code(),
                    detail = status.message(),
                    "a shielded handler ended with an error after its caller had gone",
                );
            }
            Poll::Ready(Outcome::Done(status))
        }
        Err(payload) => Poll::Ready(Outcome::Panicked(payload)),
    }
}

fn step<S: ServerStream>(
    cx: &mut Context<'_>,
    state: &RefCell<CallState<S>>,
    mut deadline: Option<Pin<&mut impl Future<Output = ()>>>,
    mut handler: Pin<&mut impl Future<Output = Status>>,
) -> Poll<Outcome> {
    loop {
        {
            let mut call = state.borrow_mut();
            let gone =
                call.poll_inbound(cx).is_ready() || call.stream_mut().poll_reset(cx).is_ready();
            if gone {
                return Poll::Ready(Outcome::Gone);
            }
        }
        if deadline
            .as_mut()
            .is_some_and(|deadline| deadline.as_mut().poll(cx).is_ready())
        {
            return Poll::Ready(Outcome::Expired);
        }
        // The handler borrows the state itself: no borrow is held here, and a
        // panic unwinds through any borrow the handler held.
        let handled = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            handler.as_mut().poll(cx)
        })) {
            Ok(handled) => handled,
            Err(payload) => return Poll::Ready(Outcome::Panicked(payload)),
        };
        let mut call = state.borrow_mut();
        // A failed read or send outranks the handler's own status.
        match (call.failed.take(), handled) {
            (Some(status), Poll::Pending) if call.lost => {
                return Poll::Ready(Outcome::Lost(status));
            }
            (Some(status), _) | (None, Poll::Ready(status)) => {
                return Poll::Ready(Outcome::Done(status));
            }
            (None, Poll::Pending) => {}
        }
        if call.poll_outbound(cx).is_pending() {
            return Poll::Pending;
        }
    }
}

/// Puts `status` into `headers`, or `Internal` if it can't be written.
pub(crate) fn put_status(status: &Status, headers: &mut HeaderMap) {
    if status.add_header(headers).is_err() {
        let _ = Status::new(Code::Internal, "the status could not be encoded").add_header(headers); // coverage: unreachable (a fixed ASCII status always encodes)
    }
}

/// A response that ends a call before any message: one header block with
/// the HTTP status, content type, metadata and gRPC status (Trailers-Only).
pub(crate) fn trailers_only(
    http_status: StatusCode,
    content_type: HeaderValue,
    metadata: &mut HeaderMap,
    status: &Status,
) -> Response<()> {
    let mut answer = Response::new(());
    *answer.status_mut() = http_status;
    let headers = answer.headers_mut();
    *headers = std::mem::take(metadata);
    headers.remove(CONTENT_LENGTH);
    headers.insert(CONTENT_TYPE, content_type);
    put_status(status, headers);
    answer
}

/// Wakes the waker in `slot`, unless it is this task's: the task runs the
/// handler next anyway.
fn wake_other(slot: &mut Option<Waker>, cx: &Context<'_>) {
    if let Some(waker) = slot.take()
        && !waker.will_wake(cx.waker())
    {
        waker.wake();
    }
}

mod lifecycle;
mod messages;

#[cfg(test)]
mod tests;
