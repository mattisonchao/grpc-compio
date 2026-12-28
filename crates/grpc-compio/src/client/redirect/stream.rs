//! [`Redirecting`]: an attempt's stream that follows redirects.

use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};

use bytes::Bytes;
use http::{HeaderMap, Uri};

use super::{AttemptHead, FollowFuture, RedirectedCall, ServerRef, redirect_of};
use crate::Status;
use crate::client::balance::policies::OptionalLabels;
use crate::client::transport::{CallStream, Head, Peer, Reset, StreamClosed};
use crate::codec::Chunk;
use crate::routing::RemoteTarget;

mod fail_over;

/// The stream underneath.
enum Inner {
    Open(Box<dyn CallStream>),
    /// Opening at a redirect's target.
    Opening(FollowFuture),
    /// Opening at the target failed: the call fails so.
    Failed(Status),
}

/// Where the response is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// No head went up yet.
    Head,
    /// Headers went up, and no response message yet: trailers that
    /// redirect still reopen the call.
    Body,
    /// Headers went up and the call was reopened since: the new stream's
    /// head is the old one's continuation, not to go up again.
    Reheading,
    /// The call can't be redirected any more: everything goes through.
    Committed,
}

/// What the call sent, kept to send again at a redirect's target.
struct Sent {
    chunks: Vec<Chunk>,
    bytes: usize,
    /// The request has ended.
    closed: bool,
}

/// An attempt's stream that follows redirects (see the module docs).
///
/// It keeps what the call sends, up to the call's buffer limit, until the
/// call can't be redirected any more: once a response message arrives, or
/// the response ends otherwise. A redirect then reopens the attempt at the
/// target, through the channel's [`Follow`](super::Follow), and sends the
/// request again there; a redirect past the limit of redirects, or one
/// that comes after the buffer overflowed, goes up as the `UNAVAILABLE` it
/// is.
///
/// A redirect after the response headers went up, and before any response
/// message, reopens the call too: the target's headers are dropped, and its
/// messages and trailers continue the response.
pub(crate) struct Redirecting {
    inner: Inner,
    call: Rc<RedirectedCall>,
    head: AttemptHead,
    /// `None` once the call can't be redirected any more, or kept too much.
    sent: Option<Sent>,
    hops: u32,
    /// The server the stream underneath is on.
    server: ServerRef,
    phase: Phase,
    /// Trailers read early (to check them for a redirect), for
    /// `poll_trailers`.
    trailers: Option<Option<HeaderMap>>,
    /// The sending side, waiting for a reopen.
    send_waker: Option<Waker>,
    /// The response side, waiting for a reopen.
    recv_waker: Option<Waker>,
}

impl Redirecting {
    /// `stream`, opened with `head`, following the redirects its responses
    /// name for `call`.
    pub(crate) fn wrap(
        stream: Box<dyn CallStream>,
        call: Rc<RedirectedCall>,
        head: AttemptHead,
    ) -> Box<dyn CallStream> {
        let server = call.server;
        Self::wrap_on(stream, call, head, server)
    }

    /// [`wrap`](Self::wrap), for a stream on `server` rather than on the
    /// server of the call's first attempt.
    pub(crate) fn wrap_on(
        stream: Box<dyn CallStream>,
        call: Rc<RedirectedCall>,
        head: AttemptHead,
        server: ServerRef,
    ) -> Box<dyn CallStream> {
        Box::new(Redirecting {
            inner: Inner::Open(stream),
            call,
            head,
            sent: Some(Sent {
                chunks: Vec::new(),
                bytes: 0,
                closed: false,
            }),
            hops: 0,
            server,
            phase: Phase::Head,
            trailers: None,
            send_waker: None,
            recv_waker: None,
        })
    }

    /// The call can't be redirected any more.
    fn commit(&mut self) {
        self.sent = None;
        self.phase = Phase::Committed;
    }

    /// Keeps `chunk` to send again; past the call's limit, keeps nothing
    /// more, and the call can't be redirected.
    fn keep(&mut self, chunk: &Chunk) {
        let limit = self.call.buffer_limit;
        let Some(sent) = &mut self.sent else {
            return;
        };
        let len = bytes::Buf::remaining(chunk);
        match sent.bytes.checked_add(len) {
            Some(total) if total <= limit => {
                sent.bytes = total;
                sent.chunks.push(chunk.duplicate());
            }
            _ => {
                tracing::debug!("the request outgrew the redirect buffer");
                self.sent = None;
                if matches!(self.inner, Inner::Opening(_)) {
                    // The target can't be sent the whole request now.
                    let status = Status::unavailable(
                        "the call was redirected, and its request outgrew the buffer to send it again",
                    );
                    self.inner = Inner::Failed(status);
                }
            }
        }
    }

    /// Whether a redirect to `to` can be followed: the call kept its whole
    /// request, has redirects left, and its channel is still there.
    fn can_follow(&self) -> bool {
        self.sent.is_some()
            && self
                .call
                .follow
                .upgrade()
                .is_some_and(|follow| self.hops < follow.max_redirects())
    }

    /// Tells the channel the stream's server may be gone, and the call's
    /// later attempts to go elsewhere: whether the call lost no server
    /// before.
    fn lost(&self) -> bool {
        let first = self.call.lost.replace(Some(self.server)).is_none();
        if let Some(follow) = self.call.follow.upgrade() {
            follow.lost(self.server);
        }
        first
    }

    /// Reopens the call at `to`, leaving the old stream.
    fn follow(&mut self, to: RemoteTarget) {
        let Some(follow) = self.call.follow.upgrade() else {
            return; // coverage: unreachable (`can_follow` checked it just before)
        };
        let Inner::Open(old) = &mut self.inner else {
            return; // coverage: unreachable (a redirect is read from the open stream)
        };
        // It has ended; this frees it.
        old.reset(Reset::NoError);
        self.hops += 1;
        tracing::debug!(to = %to.addr(), hops = self.hops, "following a redirect");
        self.inner = Inner::Opening(follow.follow(to, &self.call, self.head.request()));
    }

    /// Finishes a reopen in progress, sending the request again on the new
    /// stream. Ready with the stream once there is one.
    fn poll_open(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<&mut Box<dyn CallStream>, Status>> {
        if let Inner::Opening(opening) = &mut self.inner {
            let opened = ready!(opening.as_mut().poll(cx));
            self.inner = match opened {
                Ok((mut stream, server)) => {
                    self.server = server;
                    // A call that can no longer be sent again failed the
                    // open (`keep`), or dropped it (`reset`).
                    let sent = self
                        .sent
                        .as_ref()
                        .expect("an open in progress keeps the request");
                    // The transport holds what it can't send yet; a stream
                    // that can't send at all answers why.
                    let _ = sent
                        .chunks
                        .iter()
                        .try_for_each(|chunk| stream.send_data(chunk.duplicate()));
                    if sent.closed {
                        stream.close_send();
                    }
                    Inner::Open(stream)
                }
                Err(status) => {
                    tracing::debug!(%status, "a redirect's target is out of reach");
                    Inner::Failed(status)
                }
            };
            for waker in [self.send_waker.take(), self.recv_waker.take()]
                .into_iter()
                .flatten()
            {
                waker.wake();
            }
        }
        Poll::Ready(match &mut self.inner {
            Inner::Open(stream) => Ok(stream),
            Inner::Failed(status) => Err(status.clone()),
            // coverage: unreachable (finished just above)
            Inner::Opening(_) => unreachable!("finished just above"),
        })
    }

    /// `poll_open` for the response side.
    fn poll_open_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<&mut Box<dyn CallStream>, Status>> {
        if matches!(self.inner, Inner::Opening(_)) {
            self.recv_waker = Some(cx.waker().clone());
        }
        self.poll_open(cx)
    }

    fn stream(&self) -> Option<&dyn CallStream> {
        match &self.inner {
            Inner::Open(stream) => Some(stream.as_ref()),
            _ => None,
        }
    }

    /// The head of a reopened call whose headers already went up: a
    /// Trailers-Only head ends the response (its fields are the trailers),
    /// headers are dropped, and a redirect is followed again. `Ready(true)`
    /// once the body can be read.
    fn poll_rehead(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<bool, Status>> {
        loop {
            let stream = ready!(self.poll_open_recv(cx))?;
            let head = ready!(stream.poll_head(cx, expired))?;
            if !head.end_stream {
                self.phase = Phase::Body;
                return Poll::Ready(Ok(true));
            }
            match redirect_of(&head.headers) {
                Some(to) if self.can_follow() => self.follow(to),
                _ => {
                    self.commit();
                    self.trailers = Some(Some(head.headers));
                    return Poll::Ready(Ok(false));
                }
            }
        }
    }
}

impl CallStream for Redirecting {
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        if matches!(self.inner, Inner::Opening(_)) {
            self.send_waker = Some(cx.waker().clone());
        }
        let replayable = self.sent.is_some();
        let Ok(stream) = ready!(self.poll_open(cx)) else {
            return Poll::Ready(Err(StreamClosed));
        };
        match ready!(stream.poll_capacity(cx, len)) {
            Ok(()) => Poll::Ready(Ok(())),
            // The server may have answered with a redirect: what is sent
            // now is kept, to be sent again at its target, and the
            // response side finds out.
            Err(StreamClosed) if replayable => Poll::Ready(Ok(())),
            Err(closed) => Poll::Ready(Err(closed)),
        }
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        self.keep(&chunk);
        let replayable = self.sent.is_some();
        match &mut self.inner {
            Inner::Open(stream) => match stream.send_data(chunk) {
                Err(StreamClosed) if replayable => Ok(()),
                sent => sent,
            },
            Inner::Opening(_) if replayable => Ok(()),
            _ => Err(StreamClosed),
        }
    }

    fn send_last_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        self.keep(&chunk);
        if let Some(sent) = &mut self.sent {
            sent.closed = true;
        }
        let replayable = self.sent.is_some();
        match &mut self.inner {
            Inner::Open(stream) => match stream.send_last_data(chunk) {
                Err(StreamClosed) if replayable => Ok(()),
                sent => sent,
            },
            Inner::Opening(_) if replayable => Ok(()),
            _ => Err(StreamClosed),
        }
    }

    fn close_send(&mut self) {
        if let Some(sent) = &mut self.sent {
            sent.closed = true;
        }
        if let Inner::Open(stream) = &mut self.inner {
            stream.close_send();
        }
    }

    fn reset(&mut self, reset: Reset) {
        self.commit();
        match &mut self.inner {
            Inner::Open(stream) => stream.reset(reset),
            // Dropping the open cancels it.
            Inner::Opening(_) => self.inner = Inner::Failed(Status::cancelled("reset")),
            Inner::Failed(_) => {}
        }
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        loop {
            let stream = ready!(self.poll_open_recv(cx))?;
            let head = match ready!(stream.poll_head(cx, expired)) {
                Ok(head) => head,
                Err(status) => {
                    // No answer at all: the server may be gone. A stream
                    // it refused unread was never there. A call that may
                    // run twice goes to another server, once.
                    if status.code() == crate::Code::Unavailable
                        && !stream.refused()
                        && self.lost()
                        && self.may_fail_over()
                    {
                        self.fail_over();
                        continue;
                    }
                    return Poll::Ready(Err(status));
                }
            };
            if !head.end_stream {
                self.phase = Phase::Body;
                return Poll::Ready(Ok(head));
            }
            match redirect_of(&head.headers) {
                Some(to) if self.can_follow() => self.follow(to),
                _ => {
                    self.commit();
                    return Poll::Ready(Ok(head));
                }
            }
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        loop {
            match self.phase {
                Phase::Committed => {
                    if self.trailers.is_some() {
                        // The response ended here already.
                        return Poll::Ready(None);
                    }
                    return match ready!(self.poll_open_recv(cx)) {
                        Ok(stream) => stream.poll_data(cx, expired),
                        Err(status) => Poll::Ready(Some(Err(status))),
                    };
                }
                Phase::Reheading => match ready!(self.poll_rehead(cx, expired)) {
                    Ok(true) => {}
                    Ok(false) => return Poll::Ready(None),
                    Err(status) => {
                        self.commit();
                        return Poll::Ready(Some(Err(status)));
                    }
                },
                Phase::Head | Phase::Body => {
                    let stream = match ready!(self.poll_open_recv(cx)) {
                        Ok(stream) => stream,
                        Err(status) => {
                            self.commit();
                            return Poll::Ready(Some(Err(status)));
                        }
                    };
                    match ready!(stream.poll_data(cx, expired)) {
                        Some(Ok(data)) if data.is_empty() => return Poll::Ready(Some(Ok(data))),
                        Some(data) => {
                            self.commit();
                            return Poll::Ready(Some(data));
                        }
                        None => {
                            // No message came: trailers that redirect
                            // reopen the call.
                            let trailers = ready!(stream.poll_trailers(cx));
                            match trailers.as_ref().and_then(redirect_of) {
                                Some(to) if self.can_follow() => {
                                    self.follow(to);
                                    self.phase = Phase::Reheading;
                                }
                                _ => {
                                    self.commit();
                                    self.trailers = Some(trailers);
                                    return Poll::Ready(None);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        if let Some(trailers) = self.trailers.take() {
            return Poll::Ready(trailers);
        }
        match ready!(self.poll_open_recv(cx)) {
            Ok(stream) => stream.poll_trailers(cx),
            Err(_) => Poll::Ready(None),
        }
    }

    fn release_capacity(&mut self, n: usize) {
        if let Inner::Open(stream) = &mut self.inner {
            stream.release_capacity(n);
        }
    }

    fn refused(&self) -> bool {
        self.stream().is_some_and(CallStream::refused)
    }

    fn closed(&self) -> Option<Status> {
        self.stream().and_then(CallStream::closed)
    }

    fn peer(&self) -> Peer {
        self.stream().map(CallStream::peer).unwrap_or_default()
    }

    fn target(&self) -> Option<&Uri> {
        self.stream().and_then(CallStream::target)
    }

    fn labels(&self) -> Option<&OptionalLabels> {
        self.stream().and_then(CallStream::labels)
    }
}
