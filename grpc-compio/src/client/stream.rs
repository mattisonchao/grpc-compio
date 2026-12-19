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

// Adapted from Oxia crates/oxia-common/src/rpc/connection.rs (`ClientStream`,
// at f07ffb00) for grpc-compio.

//! One call's stream on the client: its request messages going out, and its
//! response (headers, messages, trailers) coming in.

use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Instant;

use bytes::Bytes;
use h2::client::ResponseFuture;
use h2::{Reason, RecvStream, SendStream};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, Response, StatusCode};

use super::connection::Http2;
use crate::codec::{Chunk, CompressionEncoding, MessageDeframer, MessageSource, Outbox};
use crate::metadata::MetadataMap;
use crate::server::head::{content_subtype, is_valid_bin_value};
use crate::{Code, Status, rt};

/// One call on the client: a raw stream of encoded messages each way.
///
/// One task may send while another receives. The call's deadline fails both
/// with `DeadlineExceeded` and resets the stream with CANCEL. Dropped before
/// the call has ended, it resets the stream with CANCEL.
pub struct ClientStream {
    http2: Rc<Http2>,
    deadline: Option<Instant>,
    state: RefCell<StreamState>,
}

impl fmt::Debug for ClientStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientStream")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl ClientStream {
    pub(crate) fn new(
        http2: Rc<Http2>,
        deadline: Option<Instant>,
        response: ResponseFuture,
        send: SendStream<Chunk>,
        max_message_len: usize,
    ) -> Self {
        http2.call_started();
        ClientStream {
            http2,
            deadline,
            state: RefCell::new(StreamState {
                send,
                send_closed: false,
                outbox: Outbox::default(),
                response: ResponseState::Head(response),
                headers: None,
                body_ended: false,
                deframer: MessageDeframer::new(max_message_len),
                held: 0,
                trailers: None,
                status: None,
                sender: None,
                receiver: None,
                on_end: None,
            }),
        }
    }

    /// Sends one encoded message, once the transport has room for it.
    ///
    /// Fails with the call's status once it has ended (which may be `Ok` if
    /// the server ended it first), and with `Internal` after `close_send`.
    pub async fn send_message(&self, message: Bytes) -> Result<(), Status> {
        self.send(message, false, true).await
    }

    /// Sends one message, already compressed with the encoding that the
    /// request names in `grpc-encoding`, with the compressed flag.
    pub async fn send_compressed_message(&self, message: Bytes) -> Result<(), Status> {
        self.send(message, true, true).await
    }

    /// Queues one message (`compressed` or not) behind the ones queued
    /// before, to go out with them; waits first while the queue is full.
    /// Queued messages go out on `flush`, `close_send`, or once the queue
    /// fills.
    pub(crate) async fn queue_message(
        &self,
        message: Bytes,
        compressed: bool,
    ) -> Result<(), Status> {
        self.send(message, compressed, false).await
    }

    /// Hands every queued message to the transport, as it has room.
    pub(crate) async fn flush(&self) -> Result<(), Status> {
        self.with_deadline(|state, cx| state.poll_send(cx, &mut None, true, &self.http2))
            .await
    }

    async fn send(&self, message: Bytes, compressed: bool, flush: bool) -> Result<(), Status> {
        let mut message = Some((message, compressed));
        self.with_deadline(|state, cx| state.poll_send(cx, &mut message, flush, &self.http2))
            .await
    }

    /// Sets the encoding of the compressed response messages, from the
    /// response's `grpc-encoding`.
    pub(crate) fn set_encoding(&self, encoding: Option<CompressionEncoding>) {
        self.state.borrow_mut().deframer.set_encoding(encoding);
    }

    /// Ends the request. Does nothing once the request or the call has ended.
    pub fn close_send(&self) {
        let mut state = self.state.borrow_mut();
        if !state.send_closed && state.status.is_none() {
            // What is queued goes first; h2 holds it until the window has
            // room (at most the outbox's limit and one message).
            while let Some(chunk) = state.outbox.pop() {
                let _ = state.send.send_data(chunk, false);
            }
            let _ = state.send.send_data(Chunk::end(), true);
        }
        state.outbox.clear();
        state.send_closed = true;
    }

    /// The response headers as metadata, once they arrive. For a
    /// Trailers-Only response these are the trailers (gRPC's rule).
    pub async fn headers(&self) -> Result<MetadataMap, Status> {
        self.with_deadline(|state, cx| state.poll_headers(cx, &self.http2, false))
            .await
    }

    /// The next response message, or `None` once the call has ended with
    /// `Ok`. Fails with the call's status otherwise.
    pub async fn message(&self) -> Result<Option<Bytes>, Status> {
        let expired = self.expired();
        self.with_deadline(|state, cx| state.poll_recv(cx, &self.http2, expired))
            .await
    }

    /// The trailers, once the call has ended with `Ok`.
    pub fn trailers(&self) -> Option<MetadataMap> {
        self.state.borrow_mut().trailers.take()
    }

    /// Bytes of response received and not yet taken.
    pub fn buffered_bytes(&self) -> usize {
        self.state.borrow().deframer.buffered()
    }

    /// Whether the response has ended and every message has been taken.
    pub fn is_end_stream(&self) -> bool {
        let state = self.state.borrow();
        state.status.is_some() && state.deframer.buffered() == 0
    }

    pub(crate) fn poll_message(&self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        let expired = self.expired();
        let mut state = self.state.borrow_mut();
        if let Poll::Ready(result) = state.poll_recv(cx, &self.http2, expired) {
            return Poll::Ready(result);
        }
        if expired {
            return Poll::Ready(Err(state.finish(deadline_exceeded(), Some(Reason::CANCEL))));
        }
        Poll::Pending
    }

    /// The single message of a response to a method that doesn't stream its
    /// response, as grpc-go takes it.
    pub(crate) async fn single_message(&self) -> Result<Bytes, Status> {
        let Some(message) = self.message().await? else {
            return Err(Status::internal(
                "cardinality violation: received no response message from non-server-streaming RPC",
            ));
        };
        match self.message().await? {
            None => Ok(message),
            Some(_) => {
                let status = Status::internal(
                    "cardinality violation: expected <EOF> for non server-streaming RPCs, but received another message",
                );
                Err(self.state.borrow_mut().finish(status, Some(Reason::CANCEL)))
            }
        }
    }

    /// Polls `poll` until it is ready, or until the call's deadline passes,
    /// which ends the call.
    async fn with_deadline<T>(
        &self,
        mut poll: impl FnMut(&mut StreamState, &mut Context<'_>) -> Poll<Result<T, Status>>,
    ) -> Result<T, Status> {
        let mut expiry = pin!(self.deadline.map(rt::sleep_until));
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if let Poll::Ready(result) = poll(&mut state, cx) {
                return Poll::Ready(result);
            }
            match expiry.as_mut().as_pin_mut().map(|expiry| expiry.poll(cx)) {
                Some(Poll::Ready(())) => {
                    Poll::Ready(Err(state.finish(deadline_exceeded(), Some(Reason::CANCEL))))
                }
                _ => Poll::Pending,
            }
        })
        .await
    }

    /// Has `on_end` called once the call ends, with the status it ended with
    /// (the one its response or its failure gives the caller), or with
    /// `Cancelled` when the stream is dropped before the call has ended. Runs
    /// now if the call has already ended.
    ///
    /// It runs inline, on the task that saw the end: it should only record,
    /// as for metrics. Hooks set on one stream all run, in the order set.
    pub fn on_end(&self, on_end: impl FnOnce(&Status) + 'static) {
        let mut state = self.state.borrow_mut();
        if let Some(status) = &state.status {
            let status = status.clone();
            drop(state);
            on_end(&status);
            return;
        }
        state.on_end = Some(match state.on_end.take() {
            None => Box::new(on_end),
            Some(first) => Box::new(move |status: &Status| {
                first(status);
                on_end(status);
            }),
        });
    }

    /// The call's deadline, if it has one.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn expired(&self) -> bool {
        self.deadline.is_some_and(|deadline| deadline <= rt::now())
    }
}

impl Drop for ClientStream {
    fn drop(&mut self) {
        self.http2.call_ended();
        let state = self.state.get_mut();
        if state.status.is_none() {
            state.send.send_reset(Reason::CANCEL);
            if let Some(on_end) = state.on_end.take() {
                on_end(&Status::cancelled("the call was dropped"));
            }
        }
    }
}

/// A `ClientStream` as the source of a response `Streaming`, keeping alive
/// whatever sends the request (its task is cancelled when this is dropped).
pub(crate) struct ResponseSource {
    pub(crate) stream: Rc<ClientStream>,
    pub(crate) _sender: Option<rt::JoinHandle<()>>,
    pub(crate) deadline_timer: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl MessageSource for ResponseSource {
    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        if let Poll::Ready(result) = self.stream.poll_message(cx) {
            return Poll::Ready(result);
        }
        // Wake up when the deadline passes.
        if let Some(timer) = &mut self.deadline_timer
            && timer.as_mut().poll(cx).is_ready()
        {
            self.deadline_timer = None;
            return self.stream.poll_message(cx);
        }
        Poll::Pending
    }

    fn poll_trailers(
        &mut self,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<Option<MetadataMap>, Status>> {
        Poll::Ready(Ok(self.stream.trailers()))
    }

    fn buffered(&self) -> usize {
        self.stream.buffered_bytes()
    }

    fn is_end_stream(&self) -> bool {
        self.stream.is_end_stream()
    }
}

struct StreamState {
    send: SendStream<Chunk>,
    send_closed: bool,
    /// Request messages not yet handed to h2.
    outbox: Outbox,
    response: ResponseState,
    /// The response headers, once they arrived (taken by `headers`).
    headers: Option<HeaderMap>,
    body_ended: bool,
    deframer: MessageDeframer,
    /// Bytes read from the response whose window is still held.
    held: usize,
    /// The trailers of a call that ended with `Ok`.
    trailers: Option<MetadataMap>,
    /// The status the call ended with, once it has.
    status: Option<Status>,
    sender: Option<Waker>,
    receiver: Option<Waker>,
    /// What to call once the call has ended.
    on_end: Option<OnEnd>,
}

/// A hook to run once a call has ended.
type OnEnd = Box<dyn FnOnce(&Status)>;

enum ResponseState {
    Head(ResponseFuture),
    Body(RecvStream),
}

impl StreamState {
    /// Queues `message`, once the outbox has room, then with `flush` hands
    /// the outbox to h2 as the stream has window. Ready when done.
    fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        message: &mut Option<(Bytes, bool)>,
        flush: bool,
        http2: &Http2,
    ) -> Poll<Result<(), Status>> {
        if self.status.is_none() && self.send_closed {
            return Poll::Ready(Err(Status::internal("SendMsg called after CloseSend")));
        }
        while self.status.is_none() {
            if !self.outbox.is_full()
                && let Some((bytes, compressed)) = message.take()
            {
                self.outbox.push(bytes, compressed)?;
            }
            if message.is_none() && (!flush || self.outbox.is_empty()) {
                return Poll::Ready(Ok(()));
            }
            match self.poll_hand_on(cx) {
                Poll::Pending => {
                    self.sender = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Ready(true) => {}
                Poll::Ready(false) => break,
            }
        }
        self.outbox.clear();
        // The stream is closed: the response tells why.
        loop {
            if let Some(status) = &self.status {
                return Poll::Ready(Err(status.clone()));
            }
            self.sender = Some(cx.waker().clone());
            ready!(self.poll_response(cx, http2, false));
        }
    }

    /// Hands the next piece of the outbox to h2 once the stream has window.
    /// Ready with whether the stream is still open.
    fn poll_hand_on(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        let Some(len) = self.outbox.next_len() else {
            return Poll::Ready(true);
        };
        self.send.reserve_capacity(len);
        while self.send.capacity() == 0 {
            match ready!(self.send.poll_capacity(cx)) {
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return Poll::Ready(false),
            }
        }
        let chunk = self.outbox.pop().expect("checked: next_len");
        Poll::Ready(self.send.send_data(chunk, false).is_ok())
    }

    fn poll_headers(
        &mut self,
        cx: &mut Context<'_>,
        http2: &Http2,
        expired: bool,
    ) -> Poll<Result<MetadataMap, Status>> {
        loop {
            if let Some(headers) = self.headers.take() {
                return Poll::Ready(Ok(MetadataMap::from_headers(headers)));
            }
            if let Some(status) = &self.status {
                return Poll::Ready(match status.code() {
                    // Trailers-Only with OK: the metadata came in the trailers.
                    Code::Ok => Ok(self.trailers.clone().unwrap_or_default()),
                    _ => Err(status.clone()),
                });
            }
            ready!(self.poll_response(cx, http2, expired));
        }
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        http2: &Http2,
        expired: bool,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        loop {
            match self.deframer.take_message() {
                Ok(Some(message)) => {
                    self.release(false);
                    return Poll::Ready(Ok(Some(message)));
                }
                Ok(None) => {}
                Err(status) => return Poll::Ready(Err(self.finish(status, Some(Reason::CANCEL)))),
            }
            if let Some(status) = &self.status {
                return Poll::Ready(match status.code() {
                    Code::Ok if self.deframer.buffered() > 0 => {
                        Err(Status::internal("unexpected EOF"))
                    }
                    Code::Ok => Ok(None),
                    _ => Err(status.clone()),
                });
            }
            if self.poll_response(cx, http2, expired).is_pending() {
                self.release(true);
                self.receiver = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
    }

    /// Reads what has arrived of the response: its headers, a frame, or its
    /// trailers. Ready once it has read one.
    fn poll_response(&mut self, cx: &mut Context<'_>, http2: &Http2, expired: bool) -> Poll<()> {
        match &mut self.response {
            ResponseState::Head(response) => match ready!(Pin::new(response).poll(cx)) {
                Ok(response) => self.on_head(response),
                Err(error) => {
                    self.finish(http2.status_of(&error, expired), None);
                }
            },
            ResponseState::Body(body) if !self.body_ended => match ready!(body.poll_data(cx)) {
                Some(Ok(data)) => {
                    self.held += data.len();
                    self.deframer.push(data);
                    self.receiver.take().into_iter().for_each(Waker::wake);
                }
                Some(Err(error)) => {
                    self.finish(http2.status_of(&error, expired), None);
                }
                None => self.body_ended = true,
            },
            ResponseState::Body(body) => {
                let status = match ready!(body.poll_trailers(cx)).ok().flatten() {
                    Some(trailers) => self.take_trailers(trailers),
                    None => Status::internal("server closed the stream without sending trailers"),
                };
                let reset = (!self.send_closed).then_some(Reason::NO_ERROR);
                self.finish(status, reset);
            }
        }
        Poll::Ready(())
    }

    fn on_head(&mut self, response: Response<RecvStream>) {
        let (head, body) = response.into_parts();
        if let Err(status) = check_head(head.status, &head.headers) {
            self.finish(status, Some(Reason::PROTOCOL_ERROR));
        } else if body.is_end_stream() {
            // Trailers-Only.
            let status = self.take_trailers(head.headers);
            let reset = (!self.send_closed).then_some(Reason::NO_ERROR);
            self.finish(status, reset);
        } else {
            self.headers = Some(head.headers);
            self.response = ResponseState::Body(body);
        }
        self.receiver.take().into_iter().for_each(Waker::wake);
    }

    /// The status in `trailers`, keeping the rest as the call's trailing
    /// metadata.
    fn take_trailers(&mut self, trailers: HeaderMap) -> Status {
        let status = trailer_status(&trailers);
        self.trailers = Some(MetadataMap::from_headers(trailers));
        status
    }

    /// Ends the call with `status`, unless it has ended; returns the status
    /// it ended with. `reset` resets the stream.
    fn finish(&mut self, status: Status, reset: Option<Reason>) -> Status {
        if self.status.is_none() {
            if let Some(reason) = reset {
                self.send.send_reset(reason);
            }
            self.status = Some(status);
            for waker in [self.sender.take(), self.receiver.take()]
                .into_iter()
                .flatten()
            {
                waker.wake();
            }
            if let Some(on_end) = self.on_end.take() {
                on_end(self.status.as_ref().expect("set"));
            }
        }
        self.status.clone().expect("set")
    }

    /// Gives back the window of the bytes taken, and, while waiting, of the
    /// message being waited for.
    fn release(&mut self, waits: bool) {
        let ResponseState::Body(body) = &mut self.response else {
            return;
        };
        let buffered = self.deframer.buffered();
        let keep = match (waits, self.deframer.next_len()) {
            (false, _) => buffered,
            (true, Some(len)) => buffered.saturating_sub(len),
            (true, None) => 0,
        };
        if self.held > keep {
            let _ = body.flow_control().release_capacity(self.held - keep);
            self.held = keep;
        }
    }
}

/// Checks the response headers as grpc-go does: a response that isn't gRPC
/// fails with the code its HTTP status maps to, and malformed binary
/// metadata with `Internal`.
fn check_head(http_status: StatusCode, headers: &HeaderMap) -> Result<(), Status> {
    let content_type = headers.get(CONTENT_TYPE);
    let is_grpc = content_type.is_some_and(|value| content_subtype(value.as_bytes()).is_some());
    if !is_grpc {
        let code = match http_status.as_u16() {
            400 => Code::Internal,
            401 => Code::Unauthenticated,
            403 => Code::PermissionDenied,
            404 => Code::Unimplemented,
            429 | 502..=504 => Code::Unavailable,
            _ => Code::Unknown,
        };
        let content_type_error = match content_type {
            Some(value) => format!("transport: received unexpected content-type {value:?}"),
            None => "malformed header: missing HTTP content-type".to_owned(),
        };
        let message = format!(
            "unexpected HTTP status code received from server: {} ({}); {content_type_error}",
            http_status.as_u16(),
            http_status.canonical_reason().unwrap_or_default(),
        );
        return Err(Status::new(code, message));
    }
    check_bin_headers(headers)
}

fn check_bin_headers(headers: &HeaderMap) -> Result<(), Status> {
    let bad = headers.iter().find(|(name, value)| {
        name.as_str().ends_with("-bin") && !is_valid_bin_value(value.as_bytes())
    });
    match bad {
        Some((name, _)) => Err(Status::internal(format!(
            "transport: malformed {name}: illegal base64 data"
        ))),
        None => Ok(()),
    }
}

/// The status in a call's trailers: `Unknown` without a `grpc-status`.
fn trailer_status(trailers: &HeaderMap) -> Status {
    if let Err(status) = check_bin_headers(trailers) {
        return status;
    }
    Status::from_header_map(trailers)
        .unwrap_or_else(|| Status::unknown("missing grpc-status in the trailers"))
}

/// The code of a call the server reset with `reason`, as grpc-go maps it.
pub(crate) fn reason_code(reason: Reason) -> Code {
    match reason {
        Reason::FLOW_CONTROL_ERROR | Reason::ENHANCE_YOUR_CALM => Code::ResourceExhausted,
        Reason::REFUSED_STREAM => Code::Unavailable,
        Reason::CANCEL => Code::Cancelled,
        Reason::INADEQUATE_SECURITY => Code::PermissionDenied,
        Reason::NO_ERROR
        | Reason::PROTOCOL_ERROR
        | Reason::INTERNAL_ERROR
        | Reason::SETTINGS_TIMEOUT
        | Reason::STREAM_CLOSED
        | Reason::FRAME_SIZE_ERROR
        | Reason::COMPRESSION_ERROR
        | Reason::CONNECT_ERROR
        | Reason::HTTP_1_1_REQUIRED => Code::Internal,
        _ => Code::Unknown,
    }
}

pub(crate) fn deadline_exceeded() -> Status {
    Status::deadline_exceeded("context deadline exceeded")
}
