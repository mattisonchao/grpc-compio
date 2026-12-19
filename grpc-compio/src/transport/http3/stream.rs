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
use http::{HeaderMap, Response};

use crate::codec::Chunk;
use crate::rt;
use crate::transport::shutdown::Waiter;
use crate::transport::stream::{ServerStream, StreamGone};

/// The sending half of a request stream.
pub(super) type SendHalf = RequestStream<compio::quic::h3::SendStream<Chunk>, Chunk>;
/// The receiving half of a request stream.
pub(super) type RecvHalf = RequestStream<compio::quic::RecvStream, Chunk>;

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
    recv: RecvHalf,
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
    sending: Sending,
    /// The response went out whole (trailers or Trailers-Only).
    ended: bool,
    /// Completes when the QUIC connection ends.
    connection: Waiter,
}

impl H3ServerStream {
    pub(super) fn new(send: SendHalf, recv: RecvHalf, window: usize, connection: Waiter) -> Self {
        H3ServerStream {
            recv,
            recv_ended: false,
            recv_failed: false,
            peeked: None,
            held: 0,
            window: window.max(1),
            reader: None,
            sending: Sending::Idle(Box::new(send)),
            ended: false,
            connection,
        }
    }

    /// Reads the next piece of the request from QUIC.
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        match self.recv.poll_recv_data(cx) {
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
            Sending::Done => Poll::Ready(Err(StreamGone)),
            Sending::Busy(op) => {
                let (send, result) = std::task::ready!(op.as_mut().poll(cx));
                if result.is_ok() {
                    self.sending = Sending::Idle(Box::new(send));
                    Poll::Ready(Ok(()))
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
            Sending::Done => return Err(StreamGone),
        };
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
            Sending::Done => return Err(StreamGone),
        };
        self.ended = true;
        rt::spawn(async move {
            if let (send, Ok(())) = earlier.await {
                op(send).await;
            }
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
            if self.recv_failed {
                Poll::Ready(Some(Err(StreamGone)))
            } else {
                Poll::Ready(None)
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
        if self.connection.poll_closed(cx).is_ready() {
            return Poll::Ready(());
        }
        // Flush the send in flight; a failed one means the client stopped
        // reading the response.
        if !self.ended && matches!(self.poll_sent(cx), Poll::Ready(Err(_))) {
            return Poll::Ready(());
        }
        // While over the window, read one piece ahead to see a reset.
        if !self.recv_ended && self.peeked.is_none() && self.held >= self.window {
            match self.poll_recv(cx) {
                Poll::Ready(Some(Ok(data))) => self.peeked = Some(data),
                Poll::Ready(Some(Err(StreamGone))) => return Poll::Ready(()),
                Poll::Ready(None) | Poll::Pending => {}
            }
        }
        Poll::Pending
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        if end {
            return self.finish_with(|mut send| async move {
                if send.send_response(head).await.is_ok() {
                    let _ = send.finish().await;
                }
            });
        }
        self.then(|mut send| async move {
            let result = send.send_response(head).await;
            (send, result)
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

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.finish_with(|mut send| async move {
            if send.send_trailers(trailers).await.is_ok() {
                let _ = send.finish().await;
            }
        })
    }
}

impl Drop for H3ServerStream {
    fn drop(&mut self) {
        if !self.recv_ended {
            self.recv.stop_sending(Code::H3_NO_ERROR);
        }
        if self.ended {
            return;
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
            Sending::Done => {}
        }
    }
}
