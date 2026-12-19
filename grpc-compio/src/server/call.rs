// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from Oxia crates/oxia-common/src/rpc/grpc_server.rs (at f07ffb00) for
// grpc-compio: generic over the call-transport boundary.

//! Running one call on the server: reading the request body, handing
//! messages to the handler, sending its messages, and ending the call.
//!
//! The frames of a request are read as they arrive, so the transport never
//! holds unread frames, but their window goes back to the client only as the
//! handler takes their messages. A handler that stops
//! reading holds back its own stream after one window, not the connection.
//! While the handler waits for a message that hasn't fully arrived, that
//! message's bytes are released, so a message larger than the window still
//! arrives.

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::codec::{MessageDeframer, Outbox};
use crate::service::ObservedCall;
use crate::transport::stream::ServerStream;
use crate::{Code, Status};

/// How a call ended.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// With a status: the handler's, or that of a read or send that failed.
    Done(Status),
    /// Its deadline passed.
    Expired,
    /// The client reset it, or the connection broke: nothing more goes out.
    Gone,
}

/// The state of a call, shared by its task and the handler's handles.
///
/// The task owns it: it reads the request frames into it, hands the
/// handler's messages to the transport, and ends the call. The handles
/// (`Requests` and `Responses`) borrow it from inside the handler's future,
/// never across an await. Only the task polls the transport, so the
/// transport always wakes the task.
pub(crate) struct CallState<S: ServerStream> {
    stream: S,
    /// The client sent the last frame of the request.
    body_ended: bool,
    deframer: MessageDeframer,
    /// Bytes read from the stream whose window is still held.
    held: usize,
    /// The waker of the handler's read, woken by new frames.
    reader: Option<Waker>,
    /// The response headers went out.
    headers_sent: bool,
    /// The handler asked for the headers to go out before any message.
    headers_requested: bool,
    /// The content type of the response.
    content_type: HeaderValue,
    /// Metadata for the response headers, set by the handler before its
    /// first message.
    initial_metadata: HeaderMap,
    /// The messages the handler has sent, until the task hands them on.
    outbox: Outbox,
    /// The waker of the handler's send, woken when the outbox has room.
    sender: Option<Waker>,
    /// The call has ended: reads and sends fail from now on.
    finished: bool,
    /// The status of the first read or send that failed; it ends the call.
    failed: Option<Status>,
    /// The server's observer following the call, if it has one.
    observed: Option<ObservedCall>,
}

impl<S: ServerStream> CallState<S> {
    pub(crate) fn new(stream: S, content_type: HeaderValue, max_message_len: usize) -> Self {
        CallState {
            stream,
            body_ended: false,
            deframer: MessageDeframer::new(max_message_len),
            held: 0,
            reader: None,
            headers_sent: false,
            headers_requested: false,
            content_type,
            initial_metadata: HeaderMap::new(),
            outbox: Outbox::default(),
            sender: None,
            finished: false,
            failed: None,
            observed: None,
        }
    }

    /// Has `observed` follow the call's messages and its end.
    pub(crate) fn observe(&mut self, observed: Option<ObservedCall>) {
        self.observed = observed;
    }

    /// Reads the request frames that have arrived. Ready when the client has
    /// gone (reset or broken connection).
    fn poll_body(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut arrived = false;
        while !self.body_ended {
            match self.stream.poll_data(cx) {
                Poll::Ready(Some(Ok(data))) => {
                    self.held += data.len();
                    self.deframer.push(data);
                }
                Poll::Ready(Some(Err(_))) => return Poll::Ready(()),
                Poll::Ready(None) => self.body_ended = true,
                Poll::Pending => break,
            }
            arrived = true;
        }
        if arrived {
            wake(&mut self.reader, cx);
        }
        Poll::Pending
    }

    /// Hands the handler's messages to the transport as it has room, after
    /// the response headers for the first one. Ready when the handler
    /// should be polled again: it waits for room in the outbox, and there is
    /// room now, or the call failed.
    fn poll_outgoing(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.headers_requested && !self.headers_sent && !self.send_head() {
            return Poll::Ready(());
        }
        if self.outbox.is_empty() {
            return Poll::Pending;
        }
        if !self.headers_sent && !self.send_head() {
            return Poll::Ready(());
        }
        while let Some(len) = self.outbox.next_len() {
            match self.stream.poll_capacity(cx, len) {
                Poll::Pending => break,
                Poll::Ready(Ok(())) => {
                    let chunk = self.outbox.pop().expect("checked: next_len");
                    if self.stream.send_data(chunk).is_err() {
                        return self.client_gone();
                    }
                }
                Poll::Ready(Err(_)) => return self.client_gone(),
            }
        }
        if self.sender.is_some() && !self.outbox.is_full() {
            wake(&mut self.sender, cx);
            return Poll::Ready(());
        }
        Poll::Pending
    }

    /// Fails the call: the client is gone. Ready, to poll the handler.
    fn client_gone(&mut self) -> Poll<()> {
        self.outbox.clear();
        self.fail(Status::cancelled("the client is gone"));
        Poll::Ready(())
    }

    /// The next request message, for the handler.
    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        if self.finished {
            return Poll::Ready(Err(Status::cancelled("the call has ended")));
        }
        let next = match self.deframer.take_message() {
            Ok(None) if !self.body_ended => {
                self.release(true);
                self.reader = Some(cx.waker().clone());
                return Poll::Pending;
            }
            Ok(None) if self.deframer.buffered() > 0 => Err(self.fail(Status::internal(
                "the request ends in the middle of a message",
            ))),
            Ok(message) => {
                self.release(false);
                if let (Some(observed), Some(_)) = (&self.observed, &message) {
                    observed.received();
                }
                Ok(message)
            }
            Err(status) => Err(self.fail(status)),
        };
        Poll::Ready(next)
    }

    /// Queues the handler's message (`compressed` or not) for the task, once
    /// the outbox has room. Fails for a message that is too long. After the
    /// call has failed or ended, the message is dropped.
    pub(crate) fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        message: &mut Option<(Bytes, bool)>,
    ) -> Poll<Result<(), Status>> {
        if self.finished || self.failed.is_some() {
            *message = None;
            return Poll::Ready(Ok(()));
        }
        if self.outbox.is_full() {
            self.sender = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let Some((bytes, compressed)) = message.take() else {
            return Poll::Ready(Ok(()));
        };
        if let Err(status) = self.outbox.push(bytes, compressed) {
            return Poll::Ready(Err(self.fail(status)));
        }
        if let Some(observed) = &self.observed {
            observed.sent();
        }
        Poll::Ready(Ok(()))
    }

    /// Records `status` as the one that ends the call, unless one was
    /// recorded before, and returns it.
    pub(crate) fn fail(&mut self, status: Status) -> Status {
        if self.failed.is_none() {
            self.failed = Some(status.clone());
        }
        status
    }

    /// Sends the response headers now. False if the client is gone.
    fn send_head(&mut self) -> bool {
        let head = response_head(&self.content_type, &mut self.initial_metadata);
        if self.stream.send_headers(head, false).is_err() {
            self.fail(Status::cancelled("the client is gone"));
            return false;
        }
        self.headers_sent = true;
        true
    }

    /// Asks for the response headers to go out before the first message.
    pub(crate) fn request_headers(&mut self) {
        self.headers_requested = true;
    }

    pub(crate) fn set_initial_metadata(&mut self, metadata: HeaderMap) {
        self.initial_metadata = metadata;
    }

    /// Request bytes received and not yet taken by the handler.
    pub(crate) fn buffered(&self) -> usize {
        self.deframer.buffered()
    }

    /// The client has sent its last message and every message has been taken.
    pub(crate) fn is_end_stream(&self) -> bool {
        self.body_ended && self.deframer.buffered() == 0
    }

    pub(crate) fn set_max_message_len(&mut self, len: usize) {
        self.deframer.set_max_len(len);
    }

    pub(crate) fn set_encoding(&mut self, encoding: Option<crate::codec::CompressionEncoding>) {
        self.deframer.set_encoding(encoding);
    }

    /// Gives back the window of the bytes the handler has taken, and, while
    /// it `waits`, of the message it waits for.
    fn release(&mut self, waits: bool) {
        let buffered = self.deframer.buffered();
        let keep = match (waits, self.deframer.next_len()) {
            (false, _) => buffered,
            (true, Some(len)) => buffered.saturating_sub(len),
            (true, None) => 0,
        };
        if self.held > keep {
            self.stream.release_capacity(self.held - keep);
            self.held = keep;
        }
    }

    /// Ends the call with `outcome`.
    pub(crate) fn finish(&mut self, outcome: Outcome) {
        if std::mem::replace(&mut self.finished, true) {
            return;
        }
        let status = match outcome {
            Outcome::Done(status) => status,
            Outcome::Expired => {
                // What the handler queued is dropped: the call is over.
                self.outbox.clear();
                Status::deadline_exceeded("deadline exceeded")
            }
            Outcome::Gone => {
                if let Some(observed) = self.observed.take() {
                    observed.end(&Status::cancelled("the client reset the call"));
                }
                return;
            }
        };
        // A streaming response asked for its headers first, or messages wait
        // to go: send the headers now, so the status goes in trailers.
        if (self.headers_requested || !self.outbox.is_empty())
            && !self.headers_sent
            && !self.send_head()
        {
            return;
        }
        // The messages still queued go before the trailers: h2 holds them
        // until the window has room (at most the outbox's limit and one
        // message).
        while let Some(chunk) = self.outbox.pop() {
            if self.stream.send_data(chunk).is_err() {
                return;
            }
        }
        if self.headers_sent {
            let mut trailers = HeaderMap::new();
            if status.add_header(&mut trailers).is_err() {
                let _ = Status::internal("bad status").add_header(&mut trailers);
            }
            let _ = self.stream.send_trailers(trailers);
        } else {
            let answer = trailers_only(
                StatusCode::OK,
                self.content_type.clone(),
                &mut self.initial_metadata,
                &status,
            );
            let _ = self.stream.send_headers(answer, true);
        }
        if let Some(observed) = self.observed.take() {
            observed.end(&status);
        }
    }
}

/// Runs `handler` for the call in `state` until it ends: polls the request
/// frames, the client's reset, the deadline and the handler.
pub(crate) async fn drive<S, H>(
    state: &RefCell<CallState<S>>,
    deadline: Option<Instant>,
    handler: H,
) -> Outcome
where
    S: ServerStream,
    H: Future<Output = Status>,
{
    let mut handler = pin!(handler);
    let mut expiry = pin!(deadline.map(crate::rt::sleep_until));
    poll_fn(|cx| poll_call(cx, state, expiry.as_mut().as_pin_mut(), handler.as_mut())).await
}

fn poll_call<S: ServerStream>(
    cx: &mut Context<'_>,
    state: &RefCell<CallState<S>>,
    mut expiry: Option<Pin<&mut impl Future<Output = ()>>>,
    mut handler: Pin<&mut impl Future<Output = Status>>,
) -> Poll<Outcome> {
    loop {
        {
            let mut call = state.borrow_mut();
            if call.poll_body(cx).is_ready() || call.stream.poll_reset(cx).is_ready() {
                return Poll::Ready(Outcome::Gone);
            }
        }
        if let Some(expiry) = &mut expiry
            && expiry.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Outcome::Expired);
        }
        let handled = handler.as_mut().poll(cx);
        let mut call = state.borrow_mut();
        if let Poll::Ready(status) = handled {
            return Poll::Ready(Outcome::Done(call.failed.take().unwrap_or(status)));
        }
        if let Some(status) = call.failed.take() {
            return Poll::Ready(Outcome::Done(status));
        }
        if call.poll_outgoing(cx).is_pending() {
            return Poll::Pending;
        }
    }
}

/// The head of a response that has messages: `:status` 200, the content
/// type, and the handler's metadata.
fn response_head(content_type: &HeaderValue, metadata: &mut HeaderMap) -> Response<()> {
    let mut head = Response::new(());
    *head.headers_mut() = std::mem::take(metadata);
    head.headers_mut()
        .insert(CONTENT_TYPE, content_type.clone());
    head
}

/// A response that ends a call before any message, in one header block
/// (Trailers-Only).
pub(crate) fn trailers_only(
    http_status: StatusCode,
    content_type: HeaderValue,
    metadata: &mut HeaderMap,
    status: &Status,
) -> Response<()> {
    let mut answer = Response::new(());
    *answer.status_mut() = http_status;
    *answer.headers_mut() = std::mem::take(metadata);
    answer.headers_mut().insert(CONTENT_TYPE, content_type);
    if status.add_header(answer.headers_mut()).is_err() {
        let _ = Status::new(Code::Internal, "bad status").add_header(answer.headers_mut());
    }
    answer
}

/// Wakes the waker in `slot`, unless it is the call task's own, which polls
/// the handler next anyway.
fn wake(slot: &mut Option<Waker>, cx: &Context<'_>) {
    if let Some(waker) = slot.take()
        && !waker.will_wake(cx.waker())
    {
        waker.wake();
    }
}
