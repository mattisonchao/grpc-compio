//! The client's call-transport boundary implemented on h2.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use h2::client::ResponseFuture;
use h2::{Reason, RecvStream, SendStream};
use http::HeaderMap;

use super::connection::Http2;
use super::transport::{CallStream, Head, Reset, StreamClosed};
use crate::Status;
use crate::codec::Chunk;

/// One call's h2 stream, on the client.
pub(crate) struct H2Call {
    http2: Rc<Http2>,
    send: SendStream<Chunk>,
    response: Response,
}

enum Response {
    Head(ResponseFuture),
    Body(RecvStream),
}

impl H2Call {
    pub(crate) fn new(http2: Rc<Http2>, response: ResponseFuture, send: SendStream<Chunk>) -> Self {
        http2.call_started();
        H2Call {
            http2,
            send,
            response: Response::Head(response),
        }
    }
}

impl Drop for H2Call {
    fn drop(&mut self) {
        self.http2.call_ended();
    }
}

fn reason(reset: Reset) -> Reason {
    match reset {
        Reset::Cancel => Reason::CANCEL,
        Reset::NoError => Reason::NO_ERROR,
        Reset::ProtocolError => Reason::PROTOCOL_ERROR,
    }
}

impl CallStream for H2Call {
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        self.send.reserve_capacity(len);
        while self.send.capacity() == 0 {
            match ready!(self.send.poll_capacity(cx)) {
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return Poll::Ready(Err(StreamClosed)),
            }
        }
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        self.send.send_data(chunk, false).map_err(|_| StreamClosed)
    }

    fn close_send(&mut self) {
        let _ = self.send.send_data(Chunk::end(), true);
    }

    fn reset(&mut self, reset: Reset) {
        self.send.send_reset(reason(reset));
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        let Response::Head(response) = &mut self.response else {
            return Poll::Ready(Err(Status::internal("the response head was taken")));
        };
        match ready!(Pin::new(response).poll(cx)) {
            Ok(response) => {
                let (head, body) = response.into_parts();
                let end_stream = body.is_end_stream();
                self.response = Response::Body(body);
                Poll::Ready(Ok(Head {
                    status: head.status,
                    headers: head.headers,
                    end_stream,
                }))
            }
            Err(error) => Poll::Ready(Err(self.http2.status_of(&error, expired))),
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        let Response::Body(body) = &mut self.response else {
            return Poll::Ready(None);
        };
        let data = ready!(body.poll_data(cx));
        Poll::Ready(data.map(|data| data.map_err(|error| self.http2.status_of(&error, expired))))
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        let Response::Body(body) = &mut self.response else {
            return Poll::Ready(None);
        };
        Poll::Ready(ready!(body.poll_trailers(cx)).ok().flatten())
    }

    fn release_capacity(&mut self, n: usize) {
        if let Response::Body(body) = &mut self.response {
            let _ = body.flow_control().release_capacity(n);
        }
    }
}
