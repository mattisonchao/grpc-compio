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
//! Memory: the bytes read and not yet taken count on the core's memory
//! budget, if it has one (see [`LoadShed::max_buffered_bytes`]). Each
//! request message is checked once, when its prefix is here and some of it
//! is still to come; one that doesn't fit fails the call, and the call's
//! bytes are dropped at once.
//!
//! [`LoadShed::max_buffered_bytes`]: crate::server::LoadShed::max_buffered_bytes

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::codec::compression::compress;
use crate::codec::{CompressionEncoding, MessageDeframer, Outbox, PREFIX_LEN, ToSend};
use crate::metadata::MetadataMap;
use crate::server::load::Buffered;
use crate::server::shutdown::Watch;
use crate::server::stream::ServerStream;
use crate::service::{HANDLER_PANICKED, Hooks, ObservedCall, Observer, OverloadEvent};
use crate::trace::{CallTrace, MessageSize};
use crate::transport::header_limits;
use crate::{Code, Status};

/// The status of a call the server cancelled when its shutdown's grace
/// passed.
const SHUTDOWN_CANCELLED: &str = "the server shut down";

/// How a call ended.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// With this status: the handler's, or that of a failed read or send.
    Done(Status),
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
    /// What the bytes buffered count against, if the core has a budget.
    budget: Option<Budget>,
    /// Why the call failed past the budget: every read fails with it.
    over_budget: Option<Status>,
}

/// A call's share of its core's memory budget.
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
    /// Counts the bytes buffered on the core, and checks the message at the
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
    stream: S,
    inbound: Inbound,
    outbound: Outbound,
    /// The call ended: reads fail and sends are dropped.
    finished: bool,
    /// The first failure of a read or a send; it becomes the call's status.
    failed: Option<Status>,
    observed: Option<ObservedCall>,
    trace: Option<CallTrace>,
    /// The hooks layers attached to the call.
    hooks: Hooks,
    /// The response-header hooks ran.
    headers_hooked: bool,
    /// The status the call ended with, for a hook attached after.
    ended: Option<Status>,
    /// compio-sim's faults for the request messages (`rt::sim::fault`).
    #[cfg(compio_sim)]
    faults: Option<crate::rt::sim::fault::MessageFaults>,
}

impl<S: ServerStream> CallState<S> {
    pub(crate) fn new(stream: S, content_type: HeaderValue, max_message_len: usize) -> Self {
        CallState {
            stream,
            inbound: Inbound {
                deframer: MessageDeframer::new(max_message_len),
                ended: false,
                held: 0,
                reader: None,
                budget: None,
                over_budget: None,
            },
            outbound: Outbound {
                head: Head::Pending,
                content_type,
                metadata: HeaderMap::new(),
                outbox: Outbox::default(),
                sender: None,
            },
            finished: false,
            failed: None,
            observed: None,
            trace: None,
            hooks: Hooks::default(),
            headers_hooked: false,
            ended: None,
            #[cfg(compio_sim)]
            faults: None,
        }
    }

    /// Records the call's end on its span.
    pub(crate) fn trace(&mut self, trace: CallTrace) {
        self.trace = Some(trace);
    }

    /// Has compio-sim's RPC faults act on the request messages.
    #[cfg(compio_sim)]
    pub(crate) fn inject_faults(&mut self, faults: Option<crate::rt::sim::fault::MessageFaults>) {
        self.faults = faults;
    }

    /// Lets the server's observer follow the messages and the end.
    pub(crate) fn observe(&mut self, observed: Option<ObservedCall>) {
        self.observed = observed;
    }

    /// Counts the call's request bytes against its core's memory budget.
    pub(crate) fn count_against(&mut self, budget: Budget) {
        self.inbound.budget = Some(budget);
    }

    /// Has `hook` see the call from now on, after the hooks attached before.
    /// On a call that has ended, only its `on_end` runs, at once, with the
    /// call's status.
    pub(crate) fn add_hook(&mut self, hook: Box<dyn crate::service::CallHook>) {
        if let Some(status) = &self.ended {
            let mut late = Hooks::default();
            late.push(hook);
            // Nothing more goes out: a change made here has no effect.
            late.end(&mut status.clone());
            return;
        }
        self.hooks.push(hook);
    }

    /// The first panic of one of the call's hooks, if one panicked.
    pub(crate) fn take_hook_panic(&mut self) -> Option<Box<dyn std::any::Any + Send>> {
        self.hooks.take_panic()
    }

    /// Runs the response-header hooks, once, on the metadata about to go
    /// out. `Err` if one panicked.
    fn hook_headers(&mut self) -> Result<(), Status> {
        if self.hooks.is_empty() || std::mem::replace(&mut self.headers_hooked, true) {
            return Ok(());
        }
        let headers = std::mem::take(&mut self.outbound.metadata);
        let mut metadata = MetadataMap::from_headers(headers);
        let result = self.hooks.response_headers(&mut metadata);
        self.outbound.metadata = metadata.into_headers();
        result
    }

    // The handler's side.

    /// The next request message.
    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        if self.finished {
            return Poll::Ready(Err(Status::cancelled("the call has ended")));
        }
        if let Some(status) = &self.inbound.over_budget {
            return Poll::Ready(Err(status.clone()));
        }
        let message = match self.inbound.deframer.take_message() {
            Err(status) => return Poll::Ready(Err(self.fail(status))),
            Ok(message) => message,
        };
        if message.is_some() {
            self.inbound.took();
        }
        // compio-sim's RPC faults: the message fails the call, or resets its
        // stream.
        #[cfg(compio_sim)]
        if message.is_some()
            && let Some(act) = self.faults.as_ref().and_then(|faults| faults.next())
        {
            use crate::rt::sim::fault::Act;
            // The site takes no other fault.
            if let Act::Reset(code) = act {
                self.stream.reset(code);
                let status = Status::cancelled("the server reset the stream");
                return Poll::Ready(Err(self.fail(status)));
            }
            if let Act::Fail(status) = act {
                return Poll::Ready(Err(self.fail(status)));
            }
        }
        if message.is_none() && !self.inbound.ended {
            self.give_back(true);
            self.inbound.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if message.is_none() && self.inbound.deframer.buffered() > 0 {
            let status = Status::internal("the request ends in the middle of a message");
            return Poll::Ready(Err(self.fail(status)));
        }
        self.give_back(false);
        if let (Some(trace), Some(message)) = (&mut self.trace, &message) {
            let deframer = &self.inbound.deframer;
            let compressed = deframer.is_last_compressed();
            let size = MessageSize::new(Some(message.len()), deframer.last_wire_len(), compressed);
            trace.message_received(size);
        }
        if let Some(observed) = &self.observed {
            match &message {
                Some(message) => {
                    observed.received(message, self.inbound.deframer.last_wire_len());
                }
                None => observed.request_end(),
            }
        }
        // The observer saw the message as it arrived; the handler gets it
        // as the hooks leave it.
        let message = match message {
            Some(message) if !self.hooks.is_empty() => match self.hooks.request(message) {
                Ok(message) => Some(message),
                Err(status) => return Poll::Ready(Err(self.fail(status))),
            },
            message => message,
        };
        Poll::Ready(Ok(message))
    }

    /// Queues `message` once the outbox has room, compressing it first when
    /// it asks to be. A message after the call ended or failed is dropped
    /// quietly.
    pub(crate) fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        message: &mut Option<ToSend>,
    ) -> Poll<Result<(), Status>> {
        if self.finished || self.failed.is_some() {
            *message = None;
            return Poll::Ready(Ok(()));
        }
        if self.outbound.outbox.is_full() {
            self.outbound.sender = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let Some(mut message) = message.take() else {
            return Poll::Ready(Ok(()));
        };
        if !self.hooks.is_empty() {
            // The headers go out with the first message, before it.
            let hooked = self.hook_headers().and_then(|()| match message {
                ToSend::Plain(plain) => self.hooks.response(plain).map(ToSend::Plain),
                ToSend::Compress(plain, encoding) => self
                    .hooks
                    .response(plain)
                    .map(|plain| ToSend::Compress(plain, encoding)),
                compressed @ ToSend::Compressed(_) => Ok(compressed),
            });
            message = match hooked {
                Ok(message) => message,
                Err(status) => return Poll::Ready(Err(self.fail(status))),
            };
        }
        // `seen` is the plain message, kept for the observer only (a
        // reference count, not a copy); `plain_len` its size, for the span.
        let mut plain_len = None;
        let (bytes, compressed, seen) = match message {
            ToSend::Plain(bytes) => {
                let seen = self.observed.as_ref().map(|_| bytes.clone());
                (bytes, false, seen)
            }
            ToSend::Compress(plain, encoding) => match compress(encoding, &plain) {
                Ok(packed) => {
                    plain_len = Some(plain.len());
                    (packed, true, self.observed.as_ref().map(|_| plain))
                }
                Err(status) => return Poll::Ready(Err(self.fail(status))), // coverage: unreachable (in-memory compression doesn't fail)
            },
            ToSend::Compressed(bytes) => (bytes, true, None),
        };
        let size = bytes.len();
        if let Err(status) = self.outbound.outbox.push(bytes, compressed) {
            return Poll::Ready(Err(self.fail(status))); // coverage: unreachable (the outbox refuses only a message over 4 GiB)
        }
        if let Some(trace) = &mut self.trace {
            let plain = plain_len.or_else(|| seen.as_ref().map(Bytes::len));
            trace.message_sent(MessageSize::new(plain, size, compressed));
        }
        if let Some(observed) = &self.observed {
            // The headers go out with the first message, before it.
            if self.outbound.head != Head::Sent {
                observed.response_headers(&mut self.outbound.metadata);
            }
            observed.sent(seen.as_deref(), size);
        }
        Poll::Ready(Ok(()))
    }

    /// Makes `status` the call's status unless one was set before; returns
    /// it either way.
    pub(crate) fn fail(&mut self, status: Status) -> Status {
        self.failed.get_or_insert_with(|| status.clone());
        status
    }

    /// The response headers go out before the first message is ready.
    pub(crate) fn request_headers(&mut self) {
        if self.outbound.head == Head::Pending {
            self.outbound.head = Head::Wanted;
        }
    }

    pub(crate) fn set_initial_metadata(&mut self, metadata: HeaderMap) {
        self.outbound.metadata = metadata;
    }

    /// Request bytes received and not taken yet.
    pub(crate) fn buffered(&self) -> usize {
        self.inbound.deframer.buffered()
    }

    /// The last request message taken arrived compressed.
    pub(crate) fn last_compressed(&self) -> bool {
        self.inbound.deframer.is_last_compressed()
    }

    /// The request ended and every message of it was taken.
    pub(crate) fn is_end_stream(&self) -> bool {
        self.inbound.ended && self.inbound.deframer.buffered() == 0
    }

    pub(crate) fn set_max_message_len(&mut self, len: usize) {
        self.inbound.deframer.set_max_len(len);
    }

    pub(crate) fn set_encoding(&mut self, encoding: Option<CompressionEncoding>) {
        self.inbound.deframer.set_encoding(encoding);
    }

    // The call task's side.

    /// Reads whatever request frames have arrived. Ready when the client is
    /// gone.
    fn poll_inbound(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut news = false;
        while !self.inbound.ended && self.inbound.over_budget.is_none() {
            match self.stream.poll_data(cx) {
                Poll::Pending => break,
                Poll::Ready(Some(Err(_))) => return Poll::Ready(()),
                Poll::Ready(Some(Ok(data))) => {
                    self.inbound.held += data.len();
                    self.inbound.deframer.push(data);
                    if let Err(status) = self.inbound.account() {
                        // Nothing more is read: the call ends with this.
                        self.inbound.release();
                        self.inbound.over_budget = Some(self.fail(status));
                    }
                }
                Poll::Ready(None) => self.inbound.ended = true,
            }
            news = true;
        }
        if news {
            wake_other(&mut self.inbound.reader, cx);
        }
        Poll::Pending
    }

    /// Moves queued messages to the transport as its window allows, the
    /// headers first. Ready when the handler should run again: a send it
    /// waits on has room now, or the call failed.
    fn poll_outbound(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let must_head = match self.outbound.head {
            Head::Sent | Head::Refused => false,
            Head::Wanted => true,
            Head::Pending => !self.outbound.outbox.is_empty(),
        };
        if must_head && !self.send_head() {
            return Poll::Ready(());
        }
        while let Some(len) = self.outbound.outbox.next_len() {
            match self.stream.poll_capacity(cx, len) {
                Poll::Pending => break,
                Poll::Ready(Err(_)) => return self.lost_client(),
                Poll::Ready(Ok(())) => {
                    let piece = self.outbound.outbox.pop().expect("next_len saw a piece");
                    if self.stream.send_data(piece).is_err() {
                        return self.lost_client();
                    }
                }
            }
        }
        let outbound = &mut self.outbound;
        if outbound.sender.is_some() && !outbound.outbox.is_full() {
            wake_other(&mut outbound.sender, cx);
            return Poll::Ready(());
        }
        Poll::Pending
    }

    /// The client went away mid-send: the call fails as cancelled.
    fn lost_client(&mut self) -> Poll<()> {
        self.outbound.outbox.clear();
        self.fail(Status::cancelled("the client is gone"));
        Poll::Ready(())
    }

    /// Sends the response headers; false (and the call failed) when the
    /// client is gone.
    fn send_head(&mut self) -> bool {
        let mut head = Response::new(());
        if let Err(status) = self.hook_headers() {
            self.fail(status);
        }
        if let Some(observed) = &self.observed {
            observed.response_headers(&mut self.outbound.metadata);
        }
        *head.headers_mut() = std::mem::take(&mut self.outbound.metadata);
        // The transport frames the body: a content-length from the handler or
        // a hook would contradict it (#200).
        head.headers_mut().remove(CONTENT_LENGTH);
        head.headers_mut()
            .insert(CONTENT_TYPE, self.outbound.content_type.clone());
        let size = header_limits::response_size(head.headers());
        let limit = self.stream.peer_header_limit();
        if let Err(status) = header_limits::check_peer_limit(size, limit, "response metadata") {
            self.outbound.head = Head::Refused;
            self.outbound.outbox.clear();
            self.fail(status);
            return false;
        }
        if self.stream.send_headers(head, false).is_err() {
            self.fail(Status::cancelled("the client is gone"));
            return false;
        }
        self.outbound.head = Head::Sent;
        true
    }

    /// Gives the transport back the window of bytes the handler is done
    /// with (see [`Inbound::returnable`]).
    fn give_back(&mut self, waits: bool) {
        let n = self.inbound.returnable(waits);
        if n > 0 {
            self.stream.release_capacity(n);
            self.inbound.held -= n;
        }
    }

    fn end_trace(&mut self, status: &Status) {
        if let Some(trace) = &mut self.trace {
            trace.end(status);
        }
    }

    /// The call ends `status`, CANCELLED, with nothing more going out (the
    /// client is gone): its hooks, span and observer end with it.
    fn end_unsent(&mut self, status: Status) {
        // A change a hook makes here has no effect.
        self.hooks.end(&mut status.clone());
        self.end_trace(&status);
        if let Some(observed) = self.observed.take() {
            observed.end_cancelled(&status);
        }
        self.ended = Some(status);
    }

    /// The client is gone before the status could go out, though no reset
    /// was seen yet.
    fn end_early(&mut self) {
        self.end_unsent(Status::cancelled("the client is gone"));
    }

    /// `status`, or the one that goes out instead when the header block
    /// carrying it would be too big for the client.
    fn fit(&self, status: Status) -> Status {
        let limit = self.stream.peer_header_limit();
        if limit.is_none() {
            return status;
        }
        let mut block = HeaderMap::new();
        put_status(&status, &mut block);
        let (size, what) = if self.outbound.head == Head::Sent {
            (header_limits::headers_size(&block), "response trailers")
        } else {
            let content_type = self.outbound.content_type.as_bytes();
            let size = header_limits::response_size(&self.outbound.metadata)
                + header_limits::field_size(CONTENT_TYPE.as_str(), content_type)
                + header_limits::headers_size(&block);
            (size, "response metadata")
        };
        match header_limits::check_peer_limit(size, limit, what) {
            Ok(()) => status,
            Err(too_big) => too_big,
        }
    }

    /// Ends the call: what is queued goes out, then the status, in trailers
    /// or as Trailers-Only. Only the first call does anything.
    pub(crate) fn finish(&mut self, outcome: Outcome) {
        if self.finished {
            return;
        }
        self.finished = true;
        // No read takes what is buffered any more.
        self.inbound.release();
        let mut status = match outcome {
            Outcome::Done(status) => status,
            Outcome::Panicked(_) => Status::unknown(HANDLER_PANICKED),
            Outcome::Expired => {
                // Too late for the queued messages.
                self.outbound.outbox.clear();
                Status::deadline_exceeded("deadline exceeded")
            }
            Outcome::Gone => {
                return self.end_unsent(Status::cancelled("the client reset the call"));
            }
            Outcome::Cancelled => {
                return self.end_unsent(Status::cancelled(SHUTDOWN_CANCELLED));
            }
        };
        let needs_head = match self.outbound.head {
            Head::Sent | Head::Refused => false,
            Head::Wanted => true,
            Head::Pending => !self.outbound.outbox.is_empty(),
        };
        // The hooks see the response headers before they go out (and count
        // against what the client takes).
        if needs_head && let Err(panicked) = self.hook_headers() {
            status = panicked;
        }
        if needs_head && !self.send_head() {
            match (&self.outbound.head, &self.failed) {
                // The headers are too big for the client: the call ends
                // Trailers-Only, with why.
                (Head::Refused, Some(failed)) => status = failed.clone(),
                _ => return self.end_early(),
            }
        }
        // h2 holds data beyond the window until it opens: at most the
        // outbox's limit plus one message.
        while let Some(piece) = self.outbound.outbox.pop() {
            if self.stream.send_data(piece).is_err() {
                return self.end_early();
            }
        }
        // The hooks see the status that goes out, and have the last word on
        // it: one too big for the client is replaced first, and again if a
        // hook made it too big.
        status = self.fit(status);
        self.hooks.end(&mut status);
        let limit = self.stream.peer_header_limit();
        let (end, status) = if self.outbound.head == Head::Sent {
            let mut trailers = HeaderMap::new();
            put_status(&status, &mut trailers);
            let size = header_limits::headers_size(&trailers);
            let (trailers, status) =
                match header_limits::check_peer_limit(size, limit, "response trailers") {
                    Ok(()) => (trailers, status),
                    Err(too_big) => {
                        let mut trailers = HeaderMap::new();
                        put_status(&too_big, &mut trailers);
                        (trailers, too_big)
                    }
                };
            (self.stream.send_trailers(trailers), status)
        } else {
            let content_type = self.outbound.content_type.clone();
            let answer = trailers_only(
                StatusCode::OK,
                content_type.clone(),
                &mut self.outbound.metadata,
                &status,
            );
            let size = header_limits::response_size(answer.headers());
            let (answer, status) =
                match header_limits::check_peer_limit(size, limit, "response metadata") {
                    Ok(()) => (answer, status),
                    Err(too_big) => {
                        let mut none = HeaderMap::new();
                        let answer =
                            trailers_only(StatusCode::OK, content_type, &mut none, &too_big);
                        (answer, too_big)
                    }
                };
            (self.stream.send_headers(answer, true), status)
        };
        // A client gone by now has nothing more to hear.
        let _ = end;
        self.end_trace(&status);
        self.ended = Some(status.clone());
        if let Some(observed) = self.observed.take() {
            observed.end(&status);
        }
    }
}

/// Runs `handler` for the call in `state` until the call ends, polling in
/// turn the request frames, a reset, the deadline, the handler and the
/// outgoing messages.
pub(crate) async fn drive<S, H>(
    state: &RefCell<CallState<S>>,
    deadline: Option<Instant>,
    cancel: &Watch,
    handler: H,
) -> Outcome
where
    S: ServerStream,
    H: Future<Output = Status>,
{
    let mut handler = pin!(handler);
    let mut deadline = pin!(deadline.map(crate::rt::sleep_until));
    poll_fn(|cx| {
        // The server's shutdown outranks everything else.
        if cancel.poll_fired(cx).is_ready() {
            return Poll::Ready(Outcome::Cancelled);
        }
        step(cx, state, deadline.as_mut().as_pin_mut(), handler.as_mut())
    })
    .await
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
            let gone = call.poll_inbound(cx).is_ready() || call.stream.poll_reset(cx).is_ready();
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
fn put_status(status: &Status, headers: &mut HeaderMap) {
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

#[cfg(test)]
mod tests;
