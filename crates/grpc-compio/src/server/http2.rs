//! The call-transport boundary implemented on h2.

use std::task::{Context, Poll, ready};

use bytes::Bytes;
use h2::server::SendResponse;
use h2::{RecvStream, SendStream};
use http::{HeaderMap, HeaderValue, Response};

use super::stream::{ServerStream, StreamGone};
use crate::codec::Chunk;

/// One call's h2 stream, on the server.
pub(crate) struct H2ServerStream {
    body: RecvStream,
    /// Until the response headers go out.
    respond: Option<SendResponse<Chunk>>,
    /// After the response headers went out.
    sending: Option<SendStream<Chunk>>,
    /// What the response headers advertise in `alt-svc`, if anything.
    alt_svc: Option<HeaderValue>,
    /// The `SETTINGS_MAX_HEADER_LIST_SIZE` the client announced.
    peer_header_limit: Option<u32>,
}

impl H2ServerStream {
    pub(crate) fn new(body: RecvStream, respond: SendResponse<Chunk>) -> Self {
        H2ServerStream {
            body,
            respond: Some(respond),
            sending: None,
            alt_svc: None,
            peer_header_limit: None,
        }
    }

    /// Has the response headers advertise `alt_svc` (another protocol the
    /// server speaks, such as HTTP/3).
    pub(crate) fn advertise(mut self, alt_svc: Option<HeaderValue>) -> Self {
        self.alt_svc = alt_svc;
        self
    }

    /// Notes the `SETTINGS_MAX_HEADER_LIST_SIZE` the client announced.
    pub(crate) fn with_peer_header_limit(mut self, limit: Option<u32>) -> Self {
        self.peer_header_limit = limit;
        self
    }
}

impl ServerStream for H2ServerStream {
    fn peer_header_limit(&self) -> Option<u32> {
        self.peer_header_limit
    }

    // coverage: unreachable (reached only by compio-sim fault sites)
    fn reset(&mut self, code: u32) {
        let reason = h2::Reason::from(code);
        match (&mut self.sending, &mut self.respond) {
            (Some(sending), _) => sending.send_reset(reason),
            (None, Some(respond)) => respond.send_reset(reason),
            (None, None) => {}
        }
    }

    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        self.body
            .poll_data(cx)
            .map(|data| data.map(|data| data.map_err(|_| StreamGone)))
    }

    fn release_capacity(&mut self, n: usize) {
        // Fails only for more than was received, which the caller never asks.
        let _ = self.body.flow_control().release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let reset = match (&mut self.sending, &mut self.respond) {
            (Some(sending), _) => sending.poll_reset(cx),
            (None, Some(respond)) => respond.poll_reset(cx),
            (None, None) => return Poll::Ready(()), // coverage: unreachable (invariant: a Trailers-Only answer goes out as the call ends (call.rs finish), and nothing polls the stream's reset after it; a refused head only fails the call (send_head) (#184))
        };
        reset.map(drop)
    }

    fn send_headers(&mut self, mut head: Response<()>, end: bool) -> Result<(), StreamGone> {
        if let Some(alt_svc) = &self.alt_svc {
            head.headers_mut()
                .entry(http::header::ALT_SVC)
                .or_insert_with(|| alt_svc.clone());
        }
        let mut respond = self.respond.take().ok_or(StreamGone)?;
        let sending = respond.send_response(head, end).map_err(|_| StreamGone)?;
        if !end {
            self.sending = Some(sending);
        }
        Ok(())
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        let sending = self.sending.as_mut().ok_or(StreamGone)?;
        sending.reserve_capacity(len);
        loop {
            if sending.capacity() > 0 {
                return Poll::Ready(Ok(()));
            }
            match ready!(sending.poll_capacity(cx)) {
                Some(Ok(_)) => continue, // coverage: unreachable (invariant: h2's poll_capacity is Ready(Some(Ok)) only with capacity above zero (h2 send.rs poll_capacity), which the capacity() check just before ruled out, in the same task (#184))
                Some(Err(_)) | None => return Poll::Ready(Err(StreamGone)), // coverage: unreachable (invariant: h2 loses a stream only in the connection task, and each call step sees that in poll_reset before it sends (call.rs step) (#184))
            }
        }
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        let sending = self.sending.as_mut().ok_or(StreamGone)?;
        sending.send_data(chunk, false).map_err(|_| StreamGone)
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        let sending = self.sending.as_mut().ok_or(StreamGone)?;
        sending.send_trailers(trailers).map_err(|_| StreamGone)
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        let sending = self.sending.as_mut().ok_or(StreamGone)?;
        sending
            .send_data(Chunk::end(), true)
            .map_err(|_| StreamGone)
    }
}
