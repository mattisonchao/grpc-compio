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

mod lifecycle;
mod response;
mod retrying;
mod state;

#[cfg(test)]
mod tests;

pub(crate) use self::response::*;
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
/// [`ClientInterceptor`](crate::service::ClientInterceptor) sees it too, and
/// can hook the rest of the call with [`hook`](ClientStream::hook). To watch
/// calls without changing them, set a
/// [`CallObserver`](crate::service::CallObserver) on the channel. Dropping it
/// before the response ends cancels the call (`RST_STREAM` with `CANCEL`).
pub struct ClientStream {
    // Boxed: the stream is returned through every layer of a call's
    // opening, and moved each time; the call's state stays put (#259).
    call: Box<RefCell<Call>>,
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
    /// What sees the call's events: its observers, and the slot-aware
    /// channel's hint reader.
    taps: Vec<Box<dyn Tap>>,
    /// The hooks that interceptors attached to the call.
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
            call: Box::new(RefCell::new(Call {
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
            })),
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
