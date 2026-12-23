//! Relaying a forwarded call between the client's stream (here, a
//! [`ServerStream`]) and the target's (a client [`CallStream`]), unread.
//!
//! One task owns both streams and moves one piece at a time each way: a
//! piece read from one side goes to the other only once that side has room
//! for it, and its bytes are given back to the side it came from only then.
//! So the relay holds at most one piece per direction, and a slow reader
//! at either end holds back the writer at the other, through both windows.

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::client::{Forwarded, StreamReset};
use crate::codec::Chunk;
use crate::routing::OWNER_SLOT;
use crate::server::shutdown::Watch;
use crate::server::stream::ServerStream;
use crate::server::trailers_only;
use crate::{Code, Status, rt};

/// Runs `work` until it ends, or `None` once the client resets `stream`
/// or `stop` fires.
pub(super) async fn until_gone<S: ServerStream, T>(
    stream: &mut S,
    stop: &Watch,
    work: impl Future<Output = T>,
) -> Option<T> {
    let mut work = pin!(work);
    poll_fn(|cx| {
        if stream.poll_reset(cx).is_ready() || stop.poll_fired(cx).is_ready() {
            return Poll::Ready(None);
        }
        work.as_mut().poll(cx).map(Some)
    })
    .await
}

/// Where the response is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Head,
    Body,
    Trailers,
}

/// A forwarded call on its way: the client's stream, `down`, and the
/// target's, `up`.
pub(super) struct Relay<S> {
    down: S,
    up: Forwarded,
    content_type: HeaderValue,
    /// Request pieces read from `down`, not yet sent `up`, each with the
    /// bytes to give back to `down` once it went.
    request: VecDeque<(Bytes, usize)>,
    /// `down`'s request has ended.
    request_read: bool,
    /// `up`'s request has ended, or can take no more.
    request_done: bool,
    response: Phase,
    /// A response piece read from `up`, not yet sent `down`.
    piece: Option<Bytes>,
}

impl<S: ServerStream> Relay<S> {
    /// A relay for the call on `down` forwarded on `up`. What was read of
    /// the request ahead of the call (for a router) goes first.
    pub(super) fn new(mut down: S, up: Forwarded, content_type: HeaderValue) -> Self {
        let mut request = VecDeque::new();
        let mut request_read = false;
        if let Some(ahead) = down.take_read_ahead() {
            let owed = ahead.len().saturating_sub(ahead.released);
            let last = ahead.read.len().saturating_sub(1);
            for (i, piece) in ahead.read.into_iter().enumerate() {
                request.push_back((piece, if i == last { owed } else { 0 }));
            }
            request_read = ahead.ended;
        }
        Relay {
            down,
            up,
            content_type,
            request,
            request_read,
            request_done: false,
            response: Phase::Head,
            piece: None,
        }
    }

    /// Relays the call until its response has ended, the client goes,
    /// `deadline` passes (`DEADLINE_EXCEEDED`) or `stop` fires
    /// (`UNAVAILABLE`); the target's stream is reset in the last three.
    pub(super) async fn run(mut self, deadline: Option<Instant>, stop: Watch) {
        let mut timer: Option<Pin<Box<dyn Future<Output = ()>>>> = None;
        poll_fn(|cx| {
            if stop.poll_fired(cx).is_ready() {
                self.up.stream.reset(StreamReset::Cancel);
                let status = Status::unavailable("the forwarding server is shutting down");
                self.answer(&status);
                return Poll::Ready(());
            }
            if let Some(at) = deadline {
                let timer = timer.get_or_insert_with(|| Box::pin(rt::sleep_until(at)));
                if timer.as_mut().poll(cx).is_ready() {
                    self.up.stream.reset(StreamReset::Cancel);
                    self.answer(&Status::new(Code::DeadlineExceeded, "Deadline Exceeded"));
                    return Poll::Ready(());
                }
            }
            self.step(cx)
        })
        .await;
    }

    /// Moves what can move; ready once the call is over here.
    fn step(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.down.poll_reset(cx).is_ready() {
            // The client went: so does the call at the target.
            self.up.stream.reset(StreamReset::Cancel);
            return Poll::Ready(());
        }
        if self.send_request(cx).is_err() {
            self.up.stream.reset(StreamReset::Cancel);
            return Poll::Ready(());
        }
        self.send_response(cx)
    }

    /// Moves request pieces up while both sides allow. `Err` when the
    /// client's stream broke.
    fn send_request(&mut self, cx: &mut Context<'_>) -> Result<(), ()> {
        let up = &mut self.up.stream;
        while !self.request_done {
            let Some((piece, _)) = self.request.front() else {
                if self.request_read {
                    up.close_send();
                    self.request_done = true;
                    break;
                }
                match self.down.poll_data(cx) {
                    Poll::Ready(Some(Ok(piece))) if piece.is_empty() => {}
                    Poll::Ready(Some(Ok(piece))) => {
                        let len = piece.len();
                        self.request.push_back((piece, len));
                    }
                    Poll::Ready(None) => self.request_read = true,
                    Poll::Ready(Some(Err(_))) => return Err(()),
                    Poll::Pending => break,
                }
                continue;
            };
            match up.poll_capacity(cx, piece.len()) {
                Poll::Ready(Ok(())) => {
                    let (piece, owed) = self.request.pop_front().expect("a piece is queued");
                    if up.send_data(Chunk::raw(piece)).is_err() {
                        self.request_done = true;
                    }
                    self.down.release_capacity(owed);
                }
                // The target won't take more: its response says why.
                Poll::Ready(Err(_)) => self.request_done = true,
                Poll::Pending => break,
            }
        }
        Ok(())
    }

    /// Moves the response down while both sides allow; ready once it has
    /// ended, or can't go on.
    fn send_response(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            match self.response {
                Phase::Head => match self.up.stream.poll_head(cx, false) {
                    Poll::Ready(Ok(head)) => {
                        let mut response = Response::new(());
                        *response.status_mut() = head.status;
                        *response.headers_mut() = without_hint(head.headers);
                        let sent = self.down.send_headers(response, head.end_stream);
                        if sent.is_err() || head.end_stream {
                            return Poll::Ready(());
                        }
                        self.response = Phase::Body;
                    }
                    Poll::Ready(Err(status)) => {
                        self.answer(&broke_off(&status));
                        return Poll::Ready(());
                    }
                    Poll::Pending => return Poll::Pending,
                },
                Phase::Body => {
                    let piece = match self.piece.take() {
                        Some(piece) => piece,
                        None => match self.up.stream.poll_data(cx, false) {
                            Poll::Ready(Some(Ok(piece))) if piece.is_empty() => continue,
                            Poll::Ready(Some(Ok(piece))) => piece,
                            Poll::Ready(None) => {
                                self.response = Phase::Trailers;
                                continue;
                            }
                            Poll::Ready(Some(Err(status))) => {
                                // The target broke off mid-response.
                                self.answer(&broke_off(&status));
                                return Poll::Ready(());
                            }
                            Poll::Pending => return Poll::Pending,
                        },
                    };
                    let len = piece.len();
                    match self.down.poll_capacity(cx, len) {
                        Poll::Ready(Ok(())) => {
                            if self.down.send_data(Chunk::raw(piece)).is_err() {
                                self.up.stream.reset(StreamReset::Cancel);
                                return Poll::Ready(());
                            }
                            self.up.stream.release_capacity(len);
                        }
                        Poll::Ready(Err(_)) => {
                            self.up.stream.reset(StreamReset::Cancel);
                            return Poll::Ready(());
                        }
                        Poll::Pending => {
                            self.piece = Some(piece);
                            return Poll::Pending;
                        }
                    }
                }
                Phase::Trailers => {
                    return match self.up.stream.poll_trailers(cx) {
                        Poll::Ready(Some(trailers)) => {
                            let _ = self.down.send_trailers(without_hint(trailers));
                            Poll::Ready(())
                        }
                        Poll::Ready(None) => {
                            let status =
                                Status::internal("the forwarded call's response had no trailers");
                            self.answer(&status);
                            Poll::Ready(())
                        }
                        Poll::Pending => Poll::Pending,
                    };
                }
            }
        }
    }

    /// Ends the client's call with `status`: in one header block before
    /// the response's head went out, in trailers after.
    fn answer(&mut self, status: &Status) {
        if self.response == Phase::Head {
            let head = trailers_only(
                StatusCode::OK,
                self.content_type.clone(),
                &mut HeaderMap::new(),
                status,
            );
            let _ = self.down.send_headers(head, true);
            return;
        }
        let mut trailers = HeaderMap::new();
        if status.add_header(&mut trailers).is_err() {
            trailers = HeaderMap::new();
            let _ = Status::internal("the status could not be encoded").add_header(&mut trailers);
        }
        let _ = self.down.send_trailers(trailers);
    }
}

/// `headers` without the target's owner-slot hint, which names a slot of
/// the target: the client called this server.
fn without_hint(mut headers: HeaderMap) -> HeaderMap {
    headers.remove(OWNER_SLOT);
    headers
}

/// The status of a call whose stream to the target failed with `status`:
/// the target's own answers come in its headers or trailers, so this is the
/// target, or the way to it, going away (a reset, a closed connection, a
/// stream it refused), whatever code the stream's end maps to.
fn broke_off(status: &Status) -> Status {
    Status::unavailable(format!(
        "the call was forwarded, and its stream to the target broke off: {}",
        status.message()
    ))
}
