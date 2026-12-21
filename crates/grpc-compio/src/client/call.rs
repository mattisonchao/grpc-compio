//! `ClientStream`: the client side of one call, on its own stream.
//!
//! The call owns its stream and is driven only by whoever awaits it: the
//! caller reading the response, and (for request streams) the task sending
//! requests. No owner sits in between. Its state is in a `RefCell` that is
//! borrowed only inside a poll, never across an await.

use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, Request, StatusCode};

use super::observe::ObservedSpans;
use super::tap::Tap;
use super::transport::{CallStream, OpenFuture, Reset};
use crate::channelz::SocketCounters;
use crate::codec::compression::compress;
use crate::codec::{CompressionEncoding, MessageDeframer, MessageSource, Outbox, ToSend};
use crate::metadata::MetadataMap;
use crate::request::CancellationHandle;
use crate::service::{CallHook, Hooks};
use crate::trace::{CallTrace, MessageSize};
use crate::transport::header_limits::{self, HeaderLimits};
use crate::{Code, Status, rt};

mod retrying;

#[cfg(test)]
mod call_tests;

use self::retrying::Retrying;
pub(crate) use self::retrying::{RetryOptions, Throttle};

/// Opens another attempt of a call: a retry, a hedged attempt, or a
/// transparent retry.
pub(crate) trait Reopen {
    fn reopen(&self, head: Request<()>) -> OpenFuture;
}

/// What a call needs besides its stream.
pub(crate) struct CallOptions {
    pub(crate) deadline: Option<Instant>,
    /// The longest response message.
    pub(crate) max_message_len: usize,
    pub(crate) cancel: Option<CancellationHandle>,
    /// How the call makes more attempts (retries, hedging, and transparent
    /// retries of a refused stream) before it commits to one.
    pub(crate) retry: Option<RetryOptions>,
    /// The longest request message the call may send.
    pub(crate) max_request_len: Option<usize>,
    /// Sees the response headers before the caller; an error fails the
    /// call.
    pub(crate) on_headers: Option<HeadersHook>,
    /// The connection's channelz counters, when its channel reports.
    pub(crate) socket: Option<Rc<SocketCounters>>,
    /// How much response metadata the call takes.
    pub(crate) header_limits: HeaderLimits,
}

/// A hook on a call's response headers.
pub(crate) type HeadersHook = Box<dyn FnMut(&mut MetadataMap) -> Result<(), Status>>;

/// The client side of a call: send request messages, then read the
/// response's headers, messages and trailers.
///
/// Generated clients and [`Grpc`](super::Grpc) use it; a
/// [`ClientLayer`](crate::service::ClientLayer) sees it too, and can hook
/// the rest of the call with [`hook`](ClientStream::hook). To watch calls
/// without changing them, set a [`CallObserver`](crate::service::CallObserver)
/// on the channel. Dropping it before the response ends cancels the call
/// (`RST_STREAM` with `CANCEL`).
pub struct ClientStream {
    call: RefCell<Call>,
    deadline: Option<Instant>,
}

impl fmt::Debug for ClientStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let call = self.call.borrow();
        f.debug_struct("ClientStream")
            .field("deadline", &self.deadline)
            .field("status", &call.status)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sending {
    Open,
    /// The request has ended.
    Closed,
    /// The stream can't send any more.
    Gone,
}

enum Receiving {
    Head,
    Body,
    Trailers,
    Done,
}

/// A hook run at the end of the call, with its trailers if the response had
/// any and whether a response head arrived.
type Hook = Box<dyn FnOnce(&Status, Option<&MetadataMap>, bool)>;

/// What a call's attempts came to (gRFC A45): how many it made after the
/// first, by kind, and how long it went without one in flight. A call
/// without a retry or hedging policy can still make one transparent retry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetryStats {
    /// Attempts made under the retry policy after the first, transparent
    /// retries not included.
    pub retries: u32,
    /// Transparent retries: attempts that stand in for one the server
    /// refused unprocessed, made without using up the policy's attempts.
    pub transparent_retries: u32,
    /// Attempts made under the hedging policy after the first.
    pub hedges: u32,
    /// The total time with no attempt in flight between the call's first
    /// attempt and its end: retry backoff, a hedging delay after every
    /// attempt failed, and the moments between an attempt's end and the
    /// next one's start.
    pub retry_delay: Duration,
}

struct Call {
    stream: Box<dyn CallStream>,
    outbox: Outbox,
    sending: Sending,
    receiving: Receiving,
    headers: Option<MetadataMap>,
    deframer: MessageDeframer,
    trailers: Option<MetadataMap>,
    /// Whether a response head (headers, or a Trailers-Only response)
    /// arrived.
    received_head: bool,
    /// The call's final status, once known.
    status: Option<Status>,
    hooks: Vec<Hook>,
    /// What sees the call's events: its observers, and the core-aware
    /// channel's hint reader.
    taps: Vec<Box<dyn Tap>>,
    /// The hooks layers attached to the call.
    call_hooks: Hooks,
    cancel: Option<CancellationHandle>,
    /// Its attempts, until it commits to one.
    retrying: Option<Retrying>,
    /// What its attempts came to, once `retrying` is gone.
    retry_stats: RetryStats,
    /// The channel's retry throttling, which a successful call refills.
    throttle: Option<Throttle>,
    deadline: Option<Instant>,
    max_request_len: Option<usize>,
    on_headers: Option<HeadersHook>,
    /// Bytes at the front of the deframer whose window went back already:
    /// the start of a message longer than what has arrived.
    released_early: usize,
    /// The call's span, which records the end.
    trace: Option<CallTrace>,
    socket: Option<Rc<SocketCounters>>,
    header_limits: HeaderLimits,
    /// The response must hold exactly one message (unary and
    /// client-streaming calls): one that ends OK with none fails INTERNAL.
    expects_one: bool,
    /// A response message has been read.
    received: bool,
    /// compio-sim's faults for the request messages (`rt::sim::fault`).
    #[cfg(compio_sim)]
    faults: Option<crate::rt::sim::fault::MessageFaults>,
    /// compio-sim's timing records of the attempts (`rt::sim::timing`).
    #[cfg(compio_sim)]
    timing: Option<crate::rt::sim::timing::CallTiming>,
}

impl ClientStream {
    pub(crate) fn new(stream: Box<dyn CallStream>, options: CallOptions) -> Self {
        let throttle = options.retry.as_ref().map(|r| r.throttle.clone());
        let retrying = options.retry.map(Retrying::new);
        ClientStream {
            deadline: options.deadline,
            call: RefCell::new(Call {
                stream,
                outbox: Outbox::default(),
                sending: Sending::Open,
                receiving: Receiving::Head,
                headers: None,
                deframer: MessageDeframer::new(options.max_message_len),
                trailers: None,
                received_head: false,
                status: None,
                hooks: Vec::new(),
                taps: Vec::new(),
                call_hooks: Hooks::default(),
                cancel: options.cancel,
                retrying,
                retry_stats: RetryStats::default(),
                throttle,
                deadline: options.deadline,
                released_early: 0,
                trace: None,
                max_request_len: options.max_request_len,
                on_headers: options.on_headers,
                socket: options.socket,
                header_limits: options.header_limits,
                expects_one: false,
                received: false,
                #[cfg(compio_sim)]
                faults: None,
                #[cfg(compio_sim)]
                timing: None,
            }),
        }
    }

    /// Records where the call went on its span, and its end once known.
    pub(crate) fn trace(&self, mut trace: CallTrace) {
        let mut call = self.call.borrow_mut();
        trace.connected(call.stream.target(), call.stream.peer().addr);
        match &call.status {
            Some(status) => {
                trace.retry_delay(call.retry_stats.retry_delay);
                trace.end(status);
            }
            None => call.trace = Some(trace),
        }
    }

    /// Sends one request message (without its prefix).
    pub async fn send_message(&self, message: Bytes) -> Result<(), Status> {
        self.queue_message(ToSend::Plain(message)).await?;
        self.flush().await
    }

    /// Sends one request message that is already compressed with the call's
    /// `grpc-encoding`.
    pub async fn send_compressed_message(&self, message: Bytes) -> Result<(), Status> {
        self.queue_message(ToSend::Compressed(message)).await?;
        self.flush().await
    }

    /// Sends one request message (without its prefix) as the last, and ends
    /// the request: the end rides on the message's last DATA frame where
    /// the stream's window allows, instead of an empty frame after it, as
    /// gRPC C++'s `WriteLast`. Like [`send_message`](Self::send_message)
    /// then [`close_send`](Self::close_send) otherwise.
    pub async fn send_last_message(&self, message: Bytes) -> Result<(), Status> {
        let queued = self.queue_message(ToSend::Plain(message)).await;
        self.close_send();
        queued
    }

    /// Queues a message, compressing it first when it asks to be; it goes
    /// out with the next flush or `close_send`, or once the queue fills.
    pub(crate) async fn queue_message(&self, message: ToSend) -> Result<(), Status> {
        #[cfg(compio_sim)]
        self.message_fault().await?;
        let full = {
            let mut call = self.call.borrow_mut();
            if call.sending != Sending::Open {
                return Err(call.send_error());
            }
            let message = if call.call_hooks.is_empty() {
                message
            } else {
                let hooked = match message {
                    ToSend::Plain(plain) => call.call_hooks.request(plain).map(ToSend::Plain),
                    ToSend::Compress(plain, encoding) => call
                        .call_hooks
                        .request(plain)
                        .map(|plain| ToSend::Compress(plain, encoding)),
                    compressed @ ToSend::Compressed(_) => Ok(compressed),
                };
                match hooked {
                    Ok(message) => message,
                    Err(status) => return Err(call.abort(status, Reset::Cancel)),
                }
            };
            // `plain` is the message before compression, for the taps.
            let (message, compressed, plain) = match message {
                ToSend::Plain(message) => (message, false, None),
                ToSend::Compress(plain, encoding) => match compress(encoding, &plain) {
                    Ok(packed) => (packed, true, Some(plain)),
                    Err(status) => return Err(call.abort(status, Reset::Cancel)), // coverage: unreachable (in-memory compression into a Vec doesn't fail)
                },
                ToSend::Compressed(message) => (message, true, None),
            };
            if let Some(max) = call.max_request_len
                && message.len() > max
            {
                let status = Status::resource_exhausted(format!(
                    "trying to send message larger than max ({} vs. {max})",
                    message.len()
                ));
                return Err(call.abort(status, Reset::Cancel));
            }
            let seen = match compressed {
                false => Some(&message),
                true => plain.as_ref(),
            };
            if let Some(seen) = seen {
                call.tap(|tap| tap.on_message_queued(seen));
            }
            let to_primary = call.buffer_message(&message, compressed);
            if call.sending != Sending::Open {
                // The buffer overflowed and the call failed.
                return Err(call.send_error());
            }
            if to_primary {
                let size = message.len();
                if let Some(trace) = &mut call.trace {
                    let plain = plain.as_ref().map(Bytes::len);
                    trace.message_sent(MessageSize::new(plain, size, compressed));
                }
                call.outbox.push(message, compressed)?;
                call.tap(|tap| tap.on_message_sent(size));
                if let Some(socket) = &call.socket {
                    socket.message_sent();
                }
            }
            call.outbox.is_full()
        };
        if full {
            self.flush().await?;
        }
        Ok(())
    }

    /// Sends what is queued, as the stream's flow control allows.
    pub(crate) async fn flush(&self) -> Result<(), Status> {
        self.until(Call::poll_flush).await
    }

    /// Sets the encoding of compressed response messages, from the
    /// response's `grpc-encoding`.
    pub(crate) fn set_encoding(&self, encoding: Option<CompressionEncoding>) {
        self.call.borrow_mut().deframer.set_encoding(encoding);
    }

    /// Ends the request: what is queued goes out first.
    pub fn close_send(&self) {
        let mut call = self.call.borrow_mut();
        if call.sending == Sending::Open {
            call.tap(|tap| tap.on_half_close());
        }
        call.close_send();
    }

    /// The response headers, once they arrive. A response that is only a
    /// status (Trailers-Only) gives that status as the error, unless it is
    /// OK.
    pub async fn headers(&self) -> Result<MetadataMap, Status> {
        self.until(Call::poll_head).await?;
        Ok(self.call.borrow_mut().headers.take().unwrap_or_default())
    }

    /// The next response message (without its prefix), or `None` after the
    /// last one when the call ended with OK. Any other final status is the
    /// error.
    pub async fn message(&self) -> Result<Option<Bytes>, Status> {
        self.until(Call::poll_message).await
    }

    /// The trailers, once the response has ended.
    pub fn trailers(&self) -> Option<MetadataMap> {
        self.call.borrow().trailers.clone()
    }

    /// Response bytes received and not read yet.
    pub fn buffered_bytes(&self) -> usize {
        self.call.borrow().deframer.buffered()
    }

    /// The response has ended and every message has been read.
    pub fn is_end_stream(&self) -> bool {
        let call = self.call.borrow();
        matches!(call.receiving, Receiving::Done) && call.deframer.buffered() == 0
    }

    pub(crate) fn poll_message(&self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        let mut call = self.call.borrow_mut();
        if let Some(status) = call.poll_cancel(cx) {
            return Poll::Ready(Err(status));
        }
        call.poll_message(cx)
    }

    /// The one message of a response that isn't a stream (a response with
    /// none, or more than one, fails `Internal`), with `decode` run on the
    /// message as soon as it arrives: one that fails to decode fails the
    /// call at once and resets the stream (RST_STREAM with CANCEL), as
    /// grpc-go's and tonic's clients do, without waiting for the end of
    /// the response. The caller gets the decode error even if the response
    /// had already ended with OK.
    pub(crate) async fn single_message_with<T>(
        &self,
        decode: impl FnOnce(Bytes) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let Some(message) = self.message().await? else {
            // The call ended OK before it was told to expect one message.
            return Err(Status::internal(NO_MESSAGE));
        };
        let message = match decode(message) {
            Ok(message) => message,
            Err(status) => {
                return Err(self.abort(status));
            }
        };
        if self.message().await?.is_some() {
            let status = Status::internal(
                "received more than one response message for a call that expects one",
            );
            return Err(self.call.borrow_mut().abort(status, Reset::Cancel));
        }
        Ok(message)
    }

    /// Has compio-sim's RPC faults act on the request messages.
    #[cfg(compio_sim)]
    pub(crate) fn inject_faults(&self, faults: Option<crate::rt::sim::fault::MessageFaults>) {
        self.call.borrow_mut().faults = faults;
    }

    /// Has compio-sim's timing records follow the attempts.
    #[cfg(compio_sim)]
    pub(crate) fn inject_timing(&self, timing: crate::rt::sim::timing::CallTiming) {
        self.call.borrow_mut().timing = Some(timing);
    }

    /// compio-sim's RPC fault for the next request message, if a rule
    /// fires: it fails the call, or waits first.
    #[cfg(compio_sim)]
    async fn message_fault(&self) -> Result<(), Status> {
        use crate::rt::sim::fault::Act;
        let act = {
            let call = self.call.borrow();
            if call.sending != Sending::Open {
                return Ok(());
            }
            call.faults.as_ref().and_then(|faults| faults.next())
        };
        // The site takes no other fault.
        if let Some(Act::Wait(Some(delay))) = act {
            crate::rt::sleep(delay).await;
        }
        if let Some(Act::Fail(status)) = act {
            return Err(self.call.borrow_mut().abort(status, Reset::Cancel));
        }
        Ok(())
    }

    /// Calls `on_end` with the call's final status once it is known: the
    /// status the caller gets, or `Cancelled` if the call is dropped first.
    /// Hooks run in the order they were set; one set after the end runs at
    /// once.
    pub(crate) fn on_end(&self, on_end: impl FnOnce(&Status) + 'static) {
        self.on_end_with_trailers(move |status, _| on_end(status));
    }

    /// As [`on_end`](Self::on_end), with the trailers if the response had
    /// any.
    pub(crate) fn on_end_with_trailers(
        &self,
        on_end: impl FnOnce(&Status, Option<&MetadataMap>) + 'static,
    ) {
        self.on_end_with_head(move |status, trailers, _| on_end(status, trailers));
    }

    /// As [`on_end_with_trailers`](Self::on_end_with_trailers), and whether a
    /// response head (headers, or a Trailers-Only response) arrived.
    pub(crate) fn on_end_with_head(
        &self,
        on_end: impl FnOnce(&Status, Option<&MetadataMap>, bool) + 'static,
    ) {
        let mut call = self.call.borrow_mut();
        match &call.status {
            Some(status) => on_end(status, call.trailers.as_ref(), call.received_head),
            None => call.hooks.push(Box::new(on_end)),
        }
    }

    /// Has `spans` see this call's events from now on, and its end.
    pub(crate) fn observe(&self, spans: ObservedSpans) {
        self.add_tap(Box::new(spans));
    }

    /// Has `tap` see this call's events from now on. It hears the server
    /// and the optional labels of the attempt in flight at once; on a call
    /// that has ended already, `tap` sees only its end, at once.
    pub(crate) fn add_tap(&self, tap: Box<dyn Tap>) {
        let mut call = self.call.borrow_mut();
        if let Some(status) = &call.status {
            tap.on_end(status, call.retry_stats);
            return;
        }
        // The attempt in flight was picked already: tell its server and its
        // labels now.
        if let Some(addr) = call.stream.peer().addr {
            tap.on_remote_addr(addr);
        }
        if let Some(labels) = call.stream.labels() {
            for (key, value) in labels.iter() {
                tap.on_optional_label(key, value);
            }
        }
        call.taps.push(tap);
    }

    /// The address of the server the call went to, when its connection has
    /// one (TCP and QUIC do; Unix sockets and in-process ones don't). After a
    /// transparent retry, the server of the retry.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.call.borrow().stream.peer().addr
    }

    /// On TLS, the certificate chain the server presented, leaf first. After
    /// a transparent retry, the server of the retry's.
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        self.call.borrow().stream.peer().certs
    }

    /// Has `hook` see, and change, this call's request messages, response
    /// headers, response messages and final status from now on, after the
    /// hooks attached before it: see [`CallHook`]. A
    /// [`ClientLayer`](crate::service::ClientLayer) attaches one to the
    /// stream its `next` opens. On a call that has ended already, only
    /// [`on_end`](CallHook::on_end) runs, at once, with the final status
    /// (a change has no effect then).
    pub fn hook(&self, hook: impl CallHook) {
        let mut call = self.call.borrow_mut();
        if let Some(status) = &call.status {
            let mut late = Hooks::default();
            late.push(Box::new(hook));
            late.end(&mut status.clone());
            return;
        }
        call.call_hooks.push(Box::new(hook));
    }

    /// The call's deadline, if it has one.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// The response must hold exactly one message: if it ends OK with
    /// none, the call ends INTERNAL, which is also what its hooks, metrics
    /// and load reports see.
    pub(crate) fn expect_one_message(&self) {
        self.call.borrow_mut().expects_one = true;
    }

    /// Ends the call early with `status`, resetting the stream (RST_STREAM
    /// with CANCEL): for an error on the client's side, such as a request
    /// message that can't be encoded. Returns the error the caller gets:
    /// the call's final status, as its hooks left it, or `status` itself if
    /// the call had already ended OK.
    pub(crate) fn abort(&self, status: Status) -> Status {
        let ended = self.call.borrow_mut().abort(status.clone(), Reset::Cancel);
        if ended.code() == Code::Ok {
            status
        } else {
            ended
        }
    }

    /// The deadline passed: ends the call with `DeadlineExceeded`.
    pub(crate) fn expire(&self) -> Status {
        self.call
            .borrow_mut()
            .abort(deadline_exceeded(), Reset::Cancel)
    }

    /// Polls `f` until it is ready, failing on cancellation and at the
    /// deadline. The deadline's timer is made only if `f` has to wait.
    async fn until<T>(
        &self,
        mut f: impl FnMut(&mut Call, &mut Context<'_>) -> Poll<Result<T, Status>>,
    ) -> Result<T, Status> {
        let mut timer: Option<Pin<Box<dyn Future<Output = ()>>>> = None;
        poll_fn(|cx| {
            {
                let mut call = self.call.borrow_mut();
                if let Some(status) = call.poll_cancel(cx) {
                    return Poll::Ready(Err(status));
                }
                if let Poll::Ready(result) = f(&mut call, cx) {
                    return Poll::Ready(result);
                }
            }
            if let Some(deadline) = self.deadline {
                let timer = timer.get_or_insert_with(|| Box::pin(rt::sleep_until(deadline)));
                if timer.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(self.expire()));
                }
            }
            Poll::Pending
        })
        .await
    }
}

impl Drop for ClientStream {
    fn drop(&mut self) {
        let call = self.call.get_mut();
        if call.status.is_none() {
            call.tap(|tap| tap.on_cancel());
            call.abort(Status::cancelled("the call was dropped"), Reset::Cancel);
        }
    }
}

impl Call {
    /// Runs `event` on each tap.
    fn tap(&self, event: impl Fn(&dyn Tap)) {
        for tap in &self.taps {
            event(tap.as_ref());
        }
    }

    /// The error of a send on a call that can't send.
    fn send_error(&self) -> Status {
        match &self.status {
            Some(status) if status.code() != Code::Ok => status.clone(),
            // A connection closed on purpose says why: CANCELLED for
            // `Channel::close`.
            _ => self
                .stream
                .closed()
                .unwrap_or_else(|| Status::unavailable("the call can't send any more")),
        }
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Status>> {
        while let Some(len) = self.outbox.next_len() {
            if self.awaiting_attempt() {
                // Kept in the replay buffer for the next attempt.
                self.outbox.clear();
                break;
            }
            if self.sending == Sending::Gone {
                return Poll::Ready(Err(self.send_error()));
            }
            let sent = match ready!(self.stream.poll_capacity(cx, len)) {
                Ok(()) => self
                    .outbox
                    .pop()
                    .is_none_or(|chunk| self.stream.send_data(chunk).is_ok()),
                Err(_) => false,
            };
            if !sent {
                if self.retries_sends() {
                    // Another attempt may replay it; the response side
                    // learns how this one failed.
                    self.outbox.clear();
                    break;
                }
                self.sending = Sending::Gone;
            }
        }
        Poll::Ready(Ok(()))
    }

    fn close_send(&mut self) {
        if self.sending != Sending::Open {
            return;
        }
        self.close_buffered();
        if self.awaiting_attempt() {
            // The next attempt replays the request, ended.
            self.outbox.clear();
            self.sending = Sending::Closed;
            return;
        }
        // Back to back: the transport holds what it can't send yet. The
        // end rides on the last piece, so a request whose last message is
        // still queued ends with its DATA frame, not an empty one after it.
        let mut next = self.outbox.pop();
        while let Some(chunk) = next.take() {
            next = self.outbox.pop();
            let sent = match next {
                Some(_) => self.stream.send_data(chunk),
                None => self.stream.send_last_data(chunk),
            };
            if sent.is_err() {
                self.sending = Sending::Gone;
                self.outbox.clear();
                return;
            }
            if next.is_none() {
                self.sending = Sending::Closed;
                return;
            }
        }
        self.stream.close_send();
        self.sending = Sending::Closed;
    }

    /// The response has ended: a request still being sent has no use any
    /// more, so it stops (RST_STREAM with NO_ERROR).
    fn stop_sending(&mut self) {
        if self.sending == Sending::Open {
            self.stream.reset(Reset::NoError);
            self.sending = Sending::Gone;
            self.outbox.clear();
        }
    }

    /// Ends the call with `status` if it hasn't ended, running its hooks.
    /// Returns the call's final status.
    fn end(&mut self, status: Status) -> Status {
        if let Some(ended) = &self.status {
            return ended.clone();
        }
        let mut status = if status.code() == Code::Ok && self.expects_one && !self.received {
            Status::internal(NO_MESSAGE)
        } else {
            status
        };
        self.call_hooks.end(&mut status);
        self.status = Some(status.clone());
        self.drop_attempts();
        let retry_stats = self.retry_stats;
        for tap in std::mem::take(&mut self.taps) {
            tap.on_end(&status, retry_stats);
        }
        if status.code() == Code::Ok
            && let Some(throttle) = &self.throttle
        {
            let mut throttler = throttle.get();
            if let Some(t) = &mut throttler {
                t.record_success();
            }
            throttle.set(throttler);
        }
        if let Some(trace) = &mut self.trace {
            trace.retry_delay(retry_stats.retry_delay);
            trace.end(&status);
        }
        for hook in std::mem::take(&mut self.hooks) {
            hook(&status, self.trailers.as_ref(), self.received_head);
        }
        status
    }

    /// Ends the call early with `status`, resetting the stream.
    fn abort(&mut self, status: Status, reset: Reset) -> Status {
        if self.status.is_none() {
            self.stream.reset(reset);
            self.sending = Sending::Gone;
            self.receiving = Receiving::Done;
            self.outbox.clear();
        }
        self.end(status)
    }

    /// The transport failed the call with `status`.
    fn fail(&mut self, status: Status) -> Status {
        // The server cancelled it as its deadline passed.
        let status = if status.code() == Code::Cancelled
            && self.deadline.is_some_and(|deadline| rt::now() >= deadline)
        {
            deadline_exceeded()
        } else {
            status
        };
        self.receiving = Receiving::Done;
        self.sending = Sending::Gone;
        self.end(status)
    }

    /// Ready with the status once the call's handle is cancelled.
    fn poll_cancel(&mut self, cx: &mut Context<'_>) -> Option<Status> {
        let handle = self.cancel.as_ref()?;
        let cancelled = pin!(handle.cancelled()).poll(cx).is_ready();
        if !cancelled {
            return None;
        }
        self.cancel = None;
        if self.status.is_none() {
            self.tap(|tap| tap.on_cancel());
        }
        Some(self.abort(Status::cancelled("the call was cancelled"), Reset::Cancel))
    }

    /// Ready once the response head has been handled.
    fn poll_head(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Status>> {
        match &self.receiving {
            Receiving::Head => {
                let head = if self.retrying.is_some() {
                    ready!(self.poll_attempts(cx))
                } else {
                    ready!(self.stream.poll_head(cx, false))
                };
                Poll::Ready(match head {
                    Ok(head) => self.on_head(head.status, head.headers, head.end_stream),
                    Err(status) => Err(self.fail(status)),
                })
            }
            Receiving::Body | Receiving::Trailers => Poll::Ready(Ok(())),
            Receiving::Done => Poll::Ready(match &self.status {
                Some(status) if status.code() != Code::Ok => Err(status.clone()),
                _ => Ok(()),
            }),
        }
    }

    fn on_head(
        &mut self,
        http_status: StatusCode,
        headers: HeaderMap,
        end_stream: bool,
    ) -> Result<(), Status> {
        self.received_head = true;
        let grpc_status = if end_stream {
            Status::from_header_map(&headers)
        } else {
            None
        };
        // As gRPC C++'s CheckServerMetadata (grpc/grpc at 9e14164,
        // src/core/ext/filters/http/client/http_client_filter.cc:59-74): a
        // `grpc-status` wins over `:status`, in headers that end the stream
        // or not; only without one does a non-200 `:status` map to a code.
        if !headers.contains_key(Status::GRPC_STATUS) {
            if http_status != StatusCode::OK {
                let status = status_of_http(http_status);
                return Err(self.abort(status, Reset::Cancel));
            }
            let grpc = headers
                .get(http::header::CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(b"application/grpc"));
            if !grpc {
                let status = Status::unknown(format!(
                    "the response's content-type is not gRPC: {:?}",
                    headers.get(http::header::CONTENT_TYPE)
                ));
                return Err(self.abort(status, Reset::Cancel));
            }
        }
        let size = header_limits::response_size(&headers);
        if let Err(status) = self.header_limits.check_received(size, "response metadata") {
            return Err(self.abort(status, Reset::Cancel));
        }
        if !end_stream {
            let mut metadata = MetadataMap::from_headers(headers);
            if let Some(hook) = &mut self.on_headers
                && let Err(status) = hook(&mut metadata)
            {
                return Err(self.abort(status, Reset::Cancel));
            }
            self.tap(|tap| tap.on_headers(&metadata));
            if let Err(status) = self.call_hooks.response_headers(&mut metadata) {
                return Err(self.abort(status, Reset::Cancel));
            }
            self.headers = Some(metadata);
            self.receiving = Receiving::Body;
            return Ok(());
        }
        // Trailers-Only: the head is the whole response.
        let status = grpc_status.unwrap_or_else(missing_grpc_status);
        let trailers = MetadataMap::from_headers(headers);
        self.tap(|tap| tap.on_trailers(&trailers));
        self.headers = Some(trailers.clone());
        self.trailers = Some(trailers);
        self.receiving = Receiving::Done;
        self.stop_sending();
        let status = self.end(status);
        if status.code() == Code::Ok {
            Ok(())
        } else {
            Err(status)
        }
    }

    /// Gives back the window of what has arrived of a message that is
    /// longer than that: it can't be read before the rest comes, and the
    /// rest can't come through a full window.
    fn release_partial(&mut self) {
        let buffered = self.deframer.buffered();
        if self.deframer.next_len().is_some_and(|len| len > buffered) {
            self.stream.release_capacity(buffered - self.released_early);
            self.released_early = buffered;
        }
    }

    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        ready!(self.poll_head(cx))?;
        loop {
            let before = self.deframer.buffered();
            match self.deframer.take_message() {
                Ok(Some(message)) => {
                    self.received = true;
                    // Window goes back to the server as messages are read.
                    let used = before - self.deframer.buffered();
                    let early = self.released_early.min(used);
                    self.released_early -= early;
                    self.stream.release_capacity(used - early);
                    let size = self.deframer.last_wire_len();
                    self.tap(|tap| tap.on_message_received(&message, size));
                    if let Some(trace) = &mut self.trace {
                        let compressed = self.deframer.is_last_compressed();
                        let size = MessageSize::new(Some(message.len()), size, compressed);
                        trace.message_received(size);
                    }
                    if let Some(socket) = &self.socket {
                        socket.message_received();
                    }
                    // The taps saw it as it arrived; the caller gets it as
                    // the hooks leave it.
                    if self.call_hooks.is_empty() {
                        return Poll::Ready(Ok(Some(message)));
                    }
                    return Poll::Ready(match self.call_hooks.response(message) {
                        Ok(message) => Ok(Some(message)),
                        Err(status) => Err(self.abort(status, Reset::Cancel)),
                    });
                }
                Ok(None) => {}
                Err(status) => return Poll::Ready(Err(self.abort(status, Reset::Cancel))),
            }
            match self.receiving {
                Receiving::Body => match ready!(self.stream.poll_data(cx, false)) {
                    Some(Ok(data)) => {
                        self.deframer.push(data);
                        self.release_partial();
                    }
                    Some(Err(status)) => return Poll::Ready(Err(self.fail(status))),
                    None => {
                        if self.deframer.buffered() > 0 {
                            let status =
                                Status::internal("the response ended in the middle of a message");
                            return Poll::Ready(Err(self.abort(status, Reset::ProtocolError)));
                        }
                        self.receiving = Receiving::Trailers;
                    }
                },
                Receiving::Trailers => {
                    let trailers = ready!(self.stream.poll_trailers(cx));
                    let size = trailers.as_ref().map_or(0, header_limits::headers_size);
                    if let Err(status) =
                        self.header_limits.check_received(size, "response trailers")
                    {
                        return Poll::Ready(Err(self.abort(status, Reset::Cancel)));
                    }
                    let status = trailers
                        .as_ref()
                        .and_then(Status::from_header_map)
                        .unwrap_or_else(missing_grpc_status);
                    self.trailers = trailers.map(MetadataMap::from_headers);
                    if let Some(trailers) = &self.trailers {
                        self.tap(|tap| tap.on_trailers(trailers));
                    }
                    self.receiving = Receiving::Done;
                    self.stop_sending();
                    self.end(status);
                }
                Receiving::Done => {
                    return Poll::Ready(match &self.status {
                        Some(status) if status.code() != Code::Ok => Err(status.clone()),
                        _ => Ok(None),
                    });
                }
                Receiving::Head => unreachable!("the head was handled"), // coverage: unreachable (the head was handled above)
            }
        }
    }
}

/// The error of a response with no message for a call that expects one.
const NO_MESSAGE: &str = "received no response message for a call that expects one";

/// The status of a response with HTTP status `status` and no gRPC status,
/// as gRPC's HTTP-to-gRPC status mapping.
fn status_of_http(status: StatusCode) -> Status {
    let code = match status.as_u16() {
        400 => Code::Internal,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::Unimplemented,
        429 | 502 | 503 | 504 => Code::Unavailable,
        _ => Code::Unknown,
    };
    let mut message = format!("unexpected HTTP status code received from server: {status}");
    if status == StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE {
        // What an HTTP/2 or HTTP/3 server answers a header block over its
        // limit; the gRPC mapping has no code of its own for it.
        message.push_str(" (the request metadata is bigger than the server takes)");
    }
    Status::new(code, message)
}

/// The status of a response that ended without a `grpc-status`: UNKNOWN,
/// as gRPC's HTTP-to-gRPC mapping gives a 200 response with no gRPC status
/// (gRPC C++, grpc-go and tonic do the same).
pub(crate) fn missing_grpc_status() -> Status {
    Status::unknown("the response ended without a grpc-status")
}

/// The status of a call whose deadline passed.
pub(crate) fn deadline_exceeded() -> Status {
    Status::deadline_exceeded("the call's deadline passed")
}

/// The response messages of a streaming call, for `Streaming`.
pub(crate) struct ResponseSource {
    pub(crate) stream: Rc<ClientStream>,
    /// The task sending the request messages. It stops when the response
    /// ends, as the request has no use then: the stream's send side is
    /// already reset, but the task may be waiting on the caller's request
    /// stream, which is dropped with it.
    pub(crate) sender: Option<rt::JoinHandle<()>>,
    pub(crate) deadline_timer: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl MessageSource for ResponseSource {
    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        if let Poll::Ready(result) = self.stream.poll_message(cx) {
            if !matches!(result, Ok(Some(_))) {
                self.sender = None;
            }
            return Poll::Ready(result);
        }
        if let Some(timer) = &mut self.deadline_timer
            && timer.as_mut().poll(cx).is_ready()
        {
            self.deadline_timer = None;
            self.sender = None;
            return Poll::Ready(Err(self.stream.expire()));
        }
        Poll::Pending
    }

    fn poll_trailers(
        &mut self,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<Option<MetadataMap>, Status>> {
        let call = self.stream.call.borrow();
        if let Some(status) = &call.status
            && status.code() != Code::Ok
        {
            return Poll::Ready(Err(status.clone()));
        }
        let trailers = call
            .trailers
            .clone()
            .map(|t| MetadataMap::from_headers(t.into_sanitized_headers()));
        Poll::Ready(Ok(trailers))
    }

    fn buffered(&self) -> usize {
        self.stream.buffered_bytes()
    }

    fn is_end_stream(&self) -> bool {
        self.stream.is_end_stream()
    }
}
