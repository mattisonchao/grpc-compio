//! The call-transport boundary implemented on an HTTP/3 request stream.
//!
//! QUIC grants a stream more credit as its data is read, so this stream
//! reads ahead only while the call holds less than a window of unreleased
//! bytes: a handler that stops taking messages holds back its own stream
//! after about two windows (what it holds, and QUIC's), as on HTTP/2.
//!
//! h3 sends only through futures, so a send in flight is kept here and
//! driven whenever the call task polls the stream (`poll_capacity` and
//! `poll_reset`). The last send, the trailers, finishes on a task of its own.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes};
use compio::quic::h3::error::{Code, StreamError};
use compio::quic::h3::server::RequestStream;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use super::quic::{H3Recv, H3Send, Reset, Stopped};
use crate::Status;
use crate::codec::Chunk;
use crate::rt;
use crate::server::call::trailers_only;
use crate::server::shutdown::Watch;
use crate::server::stream::{ServerStream, StreamGone};
use crate::transport::header_limits;

/// The sending half of a request stream.
pub(super) type SendHalf = RequestStream<H3Send<Chunk>, Chunk>;
/// The receiving half of a request stream.
pub(super) type RecvHalf = RequestStream<H3Recv, Chunk>;

type SendOp = Pin<Box<dyn Future<Output = (SendHalf, Result<(), StreamError>)>>>;

enum Sending {
    /// Nothing in flight.
    Idle(Box<SendHalf>),
    /// A send in flight.
    Busy(SendOp),
    /// The response ended, or a send failed.
    Done,
}

/// One call's HTTP/3 request stream, on the server.
pub(crate) struct H3ServerStream {
    /// Taken only by `drop`.
    recv: Option<RecvHalf>,
    /// The request body ended (or failed: `failed` says).
    recv_ended: bool,
    recv_failed: bool,
    /// A piece read ahead by `poll_reset` while over the window.
    peeked: Option<Bytes>,
    /// Bytes handed to the call and not released yet.
    held: usize,
    window: usize,
    /// The call task, waiting for room under the window.
    reader: Option<Waker>,
    /// The call task, as it last polled: woken when a send is queued, so
    /// that its next turn drives it.
    task: Option<Waker>,
    sending: Sending,
    /// The response went out whole (trailers or Trailers-Only).
    ended: bool,
    /// Completes when the QUIC connection ends.
    connection: Watch,
    /// Ready once the client stops the response (STOP_SENDING): how an
    /// abandoned call shows once its request has arrived whole.
    stopped: Option<Stopped>,
    /// Ready once the client resets the request (RESET_STREAM), seen
    /// however much of the request the call hasn't read.
    reset: Option<Reset>,
    /// Kept until the response has gone out whole: what counts the call as
    /// open on its connection.
    keep: Option<Box<dyn std::any::Any>>,
}

impl H3ServerStream {
    pub(super) fn new(
        send: SendHalf,
        recv: RecvHalf,
        window: usize,
        connection: Watch,
        watches: Option<(Stopped, Reset)>,
    ) -> Self {
        let (stopped, reset) = watches.unzip();
        H3ServerStream {
            recv: Some(recv),
            recv_ended: false,
            recv_failed: false,
            peeked: None,
            held: 0,
            window: window.max(1),
            reader: None,
            task: None,
            sending: Sending::Idle(Box::new(send)),
            ended: false,
            connection,
            stopped,
            reset,
            keep: None,
        }
    }

    /// Keeps `keep` until the response has gone out whole (its last send
    /// finished), or the stream is dropped without one.
    pub(super) fn hold_until_sent(&mut self, keep: impl std::any::Any) {
        self.keep = Some(Box::new(keep));
    }

    /// Reads the next piece of the request from QUIC.
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let Some(recv) = self.recv.as_mut() else {
            return Poll::Ready(None); // coverage: unreachable (reached only by compio-sim fault sites)
        };
        match recv.poll_recv_data(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(Some(mut data))) => {
                Poll::Ready(Some(Ok(data.copy_to_bytes(data.remaining()))))
            }
            Poll::Ready(Ok(None)) => {
                self.recv_ended = true;
                Poll::Ready(None)
            }
            Poll::Ready(Err(_)) => {
                self.recv_ended = true;
                self.recv_failed = true;
                Poll::Ready(Some(Err(StreamGone)))
            }
        }
    }

    /// Drives the send in flight. Ready with its result once there is none.
    fn poll_sent(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamGone>> {
        match &mut self.sending {
            Sending::Idle(_) => Poll::Ready(Ok(())),
            Sending::Done => Poll::Ready(Err(StreamGone)), // coverage: unreachable (race: h3 closed the stream before the handler polled again)
            Sending::Busy(op) => {
                let (send, result) = std::task::ready!(op.as_mut().poll(cx));
                if result.is_ok() {
                    self.sending = Sending::Idle(Box::new(send));
                    Poll::Ready(Ok(()))
                // coverage: unreachable (race: h3 closed the stream before the handler polled again)
                } else {
                    self.sending = Sending::Done;
                    Poll::Ready(Err(StreamGone))
                }
            }
        }
    }

    /// Runs `op` after the send in flight, if any: the call engine may hand
    /// on several pieces back to back when it ends.
    fn then<F, Fut>(&mut self, op: F) -> Result<(), StreamGone>
    where
        F: FnOnce(SendHalf) -> Fut + 'static,
        Fut: Future<Output = (SendHalf, Result<(), StreamError>)> + 'static,
    {
        self.sending = match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(send) => Sending::Busy(Box::pin(op(*send))),
            Sending::Busy(earlier) => Sending::Busy(Box::pin(async move {
                match earlier.await {
                    (send, Ok(())) => op(send).await,
                    failed => failed,
                }
            })),
            Sending::Done => return Err(StreamGone), // coverage: unreachable (race: h3 closed the stream before the handler polled again)
        };
        // Nothing polls the new send until the call task's next turn: a
        // handler that now waits for the next request message (a
        // full-duplex call) would otherwise never send this response.
        if let Some(task) = &self.task {
            task.wake_by_ref();
        }
        Ok(())
    }

    /// Hands the rest of the response to a task of its own: `op` after the
    /// send in flight.
    fn finish_with<F, Fut>(&mut self, op: F) -> Result<(), StreamGone>
    where
        F: FnOnce(SendHalf) -> Fut + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let earlier: SendOp = match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(send) => Box::pin(async move { (*send, Ok(())) }),
            Sending::Busy(earlier) => earlier,
            Sending::Done => return Err(StreamGone), // coverage: unreachable (race: h3 closed the stream before the handler polled again)
        };
        self.ended = true;
        let keep = self.keep.take();
        rt::spawn(async move {
            if let (send, Ok(())) = earlier.await {
                op(send).await;
            }
            drop(keep);
        })
        .detach();
        Ok(())
    }
}

impl ServerStream for H3ServerStream {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let next = if let Some(data) = self.peeked.take() {
            Poll::Ready(Some(Ok(data)))
        } else if self.recv_ended {
            // coverage: unreachable (race: h3 closed the stream before the handler polled again)
            if self.recv_failed {
                Poll::Ready(Some(Err(StreamGone)))
            } else {
                Poll::Ready(None) // coverage: unreachable (race: h3 closed the stream before the handler polled again)
            }
        } else if self.held >= self.window {
            self.reader = Some(cx.waker().clone());
            Poll::Pending
        } else {
            self.poll_recv(cx)
        };
        if let Poll::Ready(Some(Ok(data))) = &next {
            self.held += data.len();
        }
        next
    }

    fn receive_window(&self) -> usize {
        self.window
    }

    fn release_capacity(&mut self, n: usize) {
        let blocked = self.held >= self.window;
        self.held = self.held.saturating_sub(n);
        if blocked
            && self.held < self.window
            && let Some(reader) = self.reader.take()
        {
            reader.wake();
        }
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        remember(&mut self.task, cx);
        if self.connection.poll_fired(cx).is_ready() {
            return Poll::Ready(());
        }
        // The client gave up on the call: it stopped the response.
        if !self.ended
            && let Some(stopped) = &self.stopped
            && stopped.poll(cx).is_ready()
        {
            return Poll::Ready(());
        }
        // The client reset the request (RFC 9114 §4.1.2): seen even behind
        // request data the call hasn't read, as QUIC reports it apart.
        if !self.recv_ended
            && let Some(reset) = &self.reset
            && reset.poll(cx).is_ready()
        {
            return Poll::Ready(());
        }
        // Flush the send in flight; a failed one means the client stopped
        // reading the response.
        if !self.ended && matches!(self.poll_sent(cx), Poll::Ready(Err(_))) {
            return Poll::Ready(()); // coverage: unreachable (race: h3 closed the stream before the handler polled again)
        }
        // While over the window, read one piece ahead to see a reset.
        if !self.recv_ended && self.peeked.is_none() && self.held >= self.window {
            match self.poll_recv(cx) {
                Poll::Ready(Some(Ok(data))) => self.peeked = Some(data),
                Poll::Ready(Some(Err(StreamGone))) => return Poll::Ready(()), // coverage: unreachable (race: h3 closed the stream before the handler polled again)
                Poll::Ready(None) | Poll::Pending => {} // coverage: unreachable (race: the read-ahead finds nothing in flight while the handler is a window behind)
            }
        }
        Poll::Pending
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        // h3 refuses headers bigger than the client takes, before sending
        // anything: the call ends Trailers-Only with why instead.
        let content_type = head.headers().get(CONTENT_TYPE).cloned();
        if end {
            return self.finish_with(|mut send| async move {
                let sent = match send.send_response(head).await {
                    Err(error) if too_big(&error).is_some() => {
                        send.send_response(refusal(content_type, &error)).await
                    }
                    sent => sent,
                };
                if sent.is_ok() {
                    let _ = send.finish().await;
                } // coverage: unreachable (race: the client resets the stream before the response head is sent)
            });
        }
        self.then(|mut send| async move {
            match send.send_response(head).await {
                Err(error) if too_big(&error).is_some() => {
                    if send
                        .send_response(refusal(content_type, &error))
                        .await
                        .is_ok()
                    {
                        let _ = send.finish().await;
                    } // coverage: unreachable (race: h3 closed the stream before the handler polled again)
                    (send, Err(error))
                }
                result => (send, result),
            }
        })
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, _len: usize) -> Poll<Result<(), StreamGone>> {
        // The send in flight is the backpressure: QUIC takes it once the
        // client's window has room.
        self.poll_sent(cx)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        self.then(|mut send| async move {
            let result = send.send_data(chunk).await;
            (send, result)
        })
    }

    // coverage: unreachable (reached only by compio-sim fault sites, the only callers of `reset` on a server stream)
    fn reset(&mut self, code: u32) {
        let code = h3_code(code);
        if !self.recv_ended
            && let Some(mut recv) = self.recv.take()
        {
            recv.stop_sending(code);
        }
        // No response goes out after it: what is being sent is stopped too.
        match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(mut send) => send.stop_stream(code),
            Sending::Busy(op) => rt::spawn(async move {
                let (mut send, _) = op.await;
                send.stop_stream(code);
            })
            .detach(),
            Sending::Done => {}
        }
        self.ended = true;
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.finish_with(|mut send| async move {
            let sent = match send.send_trailers(trailers).await {
                Err(error) => match too_big(&error) {
                    Some(status) => {
                        let mut trailers = HeaderMap::new();
                        let _ = status.add_header(&mut trailers);
                        send.send_trailers(trailers).await
                    }
                    None => Err(error), // coverage: unreachable (race: h3 closed the stream before the handler polled again)
                },
                sent => sent,
            };
            if sent.is_ok() {
                let _ = send.finish().await;
            } // coverage: unreachable (race: h3 closed the stream before the handler polled again)
        })
    }
}

/// The status of a call whose headers h3 refused to send for being bigger
/// than the client takes; `None` for any other error.
fn too_big(error: &StreamError) -> Option<Status> {
    match error {
        StreamError::HeaderTooBig {
            actual_size,
            max_size,
            ..
        } => {
            let size = usize::try_from(*actual_size).unwrap_or(usize::MAX);
            let limit = u32::try_from(*max_size).unwrap_or(u32::MAX);
            header_limits::check_peer_limit(size, Some(limit), "response metadata").err()
        }
        _ => None, // coverage: unreachable (race: reached only when sending the head fails, after the client reset the stream)
    }
}

/// The Trailers-Only answer for headers h3 refused to send: `error`'s
/// status, and no metadata.
fn refusal(content_type: Option<HeaderValue>, error: &StreamError) -> Response<()> {
    let status = too_big(error).unwrap_or_else(|| Status::internal(error.to_string()));
    let content_type = content_type.unwrap_or_else(|| HeaderValue::from_static("application/grpc"));
    trailers_only(StatusCode::OK, content_type, &mut HeaderMap::new(), &status)
}

/// The HTTP/3 error for an HTTP/2 reset `code` (RFC 9114 A.4): CANCEL is
/// H3_REQUEST_CANCELLED, REFUSED_STREAM is H3_REQUEST_REJECTED, NO_ERROR is
/// H3_NO_ERROR; anything else is H3_INTERNAL_ERROR.
// coverage: unreachable (reached only by compio-sim fault sites, through `reset`)
fn h3_code(code: u32) -> Code {
    match h2::Reason::from(code) {
        h2::Reason::NO_ERROR => Code::H3_NO_ERROR,
        h2::Reason::CANCEL => Code::H3_REQUEST_CANCELLED,
        h2::Reason::REFUSED_STREAM => Code::H3_REQUEST_REJECTED,
        _ => Code::H3_INTERNAL_ERROR,
    }
}

impl Drop for H3ServerStream {
    fn drop(&mut self) {
        if self.ended {
            if !self.recv_ended {
                // The response is whole but the request isn't: read and
                // drop the rest for a moment, so a client still writing
                // (its last message, or the end of its request) isn't told
                // to stop mid-write, then ask it to stop (RFC 9114 4.1.2).
                if let Some(recv) = self.recv.take() {
                    rt::spawn(drain_then_stop(recv)).detach();
                } // coverage: unreachable (reached only by compio-sim fault sites)
            }
            return;
        }
        if !self.recv_ended
            && let Some(recv) = &mut self.recv
        {
            recv.stop_sending(Code::H3_NO_ERROR);
        }
        // The call ended without a response (the client reset it, or the
        // connection broke): reset the response too.
        match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(mut send) => send.stop_stream(Code::H3_REQUEST_CANCELLED),
            Sending::Busy(op) => rt::spawn(async move {
                let (mut send, _) = op.await;
                send.stop_stream(Code::H3_REQUEST_CANCELLED);
            })
            .detach(),
            Sending::Done => {} // coverage: unreachable (race: h3 closed the stream before the handler polled again)
        }
    }
}

/// How long, and how much, the rest of a request is read after its
/// response has gone out whole.
const DRAIN_FOR: std::time::Duration = std::time::Duration::from_secs(1);
const DRAIN_BYTES: usize = 64 * 1024;

/// Reads and drops what is left of a request whose response is whole, for
/// a moment, then asks the client to stop sending if it hasn't ended.
async fn drain_then_stop(mut recv: RecvHalf) {
    let mut read = 0;
    let drained = rt::timeout(DRAIN_FOR, async {
        loop {
            match std::future::poll_fn(|cx| recv.poll_recv_data(cx)).await {
                Ok(Some(data)) => {
                    read += data.remaining();
                    if read > DRAIN_BYTES {
                        return false;
                    }
                }
                Ok(None) => return true,
                Err(_) => return true,
            }
        }
    })
    .await;
    if drained != Ok(true) {
        recv.stop_sending(Code::H3_NO_ERROR);
    }
}

/// Keeps the waker of the task polling, replacing an older one.
fn remember(slot: &mut Option<Waker>, cx: &Context<'_>) {
    match slot {
        Some(waker) => waker.clone_from(cx.waker()),
        None => *slot = Some(cx.waker().clone()),
    }
}
