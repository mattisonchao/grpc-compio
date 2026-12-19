//! The call-transport boundary implemented on h2.

use std::task::{Context, Poll, ready};

use bytes::Bytes;
use h2::server::SendResponse;
use h2::{Reason, RecvStream, SendStream};
use http::{HeaderMap, Response};

use super::stream::{ServerStream, StreamGone};
use crate::codec::Chunk;

/// One call's h2 stream, on the server.
pub(crate) struct H2ServerStream {
    body: RecvStream,
    /// Until the response headers go out.
    respond: Option<SendResponse<Chunk>>,
    /// After the response headers went out.
    sending: Option<SendStream<Chunk>>,
}

impl H2ServerStream {
    pub(crate) fn new(body: RecvStream, respond: SendResponse<Chunk>) -> Self {
        H2ServerStream {
            body,
            respond: Some(respond),
            sending: None,
        }
    }
}

impl ServerStream for H2ServerStream {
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
            (None, None) => return Poll::Ready(()),
        };
        reset.map(drop)
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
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
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => return Poll::Ready(Err(StreamGone)),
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

    fn cancel(&mut self) {
        match (&mut self.sending, &mut self.respond) {
            (Some(sending), _) => sending.send_reset(Reason::CANCEL),
            (None, Some(respond)) => respond.send_reset(Reason::CANCEL),
            (None, None) => {}
        }
    }
}
