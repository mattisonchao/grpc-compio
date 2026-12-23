//! HTTP adapters: requests in another HTTP shape (grpc-web, from browsers)
//! turned into gRPC calls before the server checks them.
//!
//! [`Adapted`] wraps a call's stream when the adapter took the request, so
//! everything above it sees plain gRPC.

use std::fmt;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use bytes::{Buf, Bytes};
use http::header::CONTENT_LENGTH;
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode};

use super::stream::{ServerStream, StreamGone, send_in_parts};
use crate::Status;
use crate::codec::Chunk;
use crate::server::redirect::ReadAhead;

/// Looks at each request before the server checks it as gRPC, and can turn
/// a request in another HTTP shape into a gRPC call, or answer it itself.
///
/// The server asks its adapter (see
/// [`Server::http_adapter`](crate::server::Server::http_adapter)) about
/// every request, on every transport, before anything else looks at it.
/// `grpc-compio-web` implements one for grpc-web.
///
/// It runs on the slot that accepted the request, so it needs no `Send`.
///
/// ```
/// use bytes::Bytes;
/// use grpc_compio::server::{Adapt, HttpAdapter, Server};
///
/// /// Answers `GET /ping` without a gRPC call.
/// struct Ping;
///
/// impl HttpAdapter for Ping {
///     fn adapt(&self, head: &mut http::request::Parts) -> Adapt {
///         if head.method == http::Method::GET && head.uri.path() == "/ping" {
///             return Adapt::Respond(http::Response::new(Bytes::from_static(b"pong")));
///         }
///         Adapt::Pass
///     }
/// }
///
/// let server = Server::builder().http_adapter(Ping);
/// ```
pub trait HttpAdapter: 'static {
    /// Decides what becomes of the request with `head`. It may change
    /// `head` (for [`Adapt::Translate`], into a gRPC request head: method
    /// POST and a gRPC content type).
    fn adapt(&self, head: &mut http::request::Parts) -> Adapt;
}

/// What an [`HttpAdapter`] makes of a request.
#[non_exhaustive]
pub enum Adapt {
    /// Not the adapter's: the server serves the request as it is.
    Pass,
    /// The adapter answers the request with this response, and no call
    /// runs. An empty body ends the response with its headers.
    ///
    /// The server sets `content-length` to the body's length. A `HEAD`
    /// request gets the head alone: answer it with the body a `GET` would
    /// get, or with an empty body and the `content-length` a `GET` would
    /// get. A 1xx, 204 or 304 response has neither a body nor a length.
    Respond(Response<Bytes>),
    /// A call, whose request and response bodies go through this
    /// translator: the server sees the request head as the adapter left
    /// it, and plain gRPC bodies.
    Translate(Box<dyn BodyTranslator>),
}

impl fmt::Debug for Adapt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Adapt::Pass => f.write_str("Pass"),
            Adapt::Respond(response) => f.debug_tuple("Respond").field(response).finish(),
            Adapt::Translate(_) => f.write_str("Translate"),
        }
    }
}

/// Turns one call's bodies between another HTTP shape and gRPC's.
///
/// The request body goes through [`request_data`](Self::request_data) on
/// its way to the call; the response goes out through the other methods.
/// It is `Send` because a call can be handed to another slot (see
/// [`Server::route_by`](crate::server::Server::route_by)).
pub trait BodyTranslator: Send + 'static {
    /// Turns a piece of the request body into gRPC-framed bytes (possibly
    /// none, until more arrives). An error ends the call with that status.
    fn request_data(&mut self, data: Bytes) -> Result<Bytes, Status>;

    /// The request body ended. An error (say, a piece left over) ends the
    /// call with that status.
    fn request_end(&mut self) -> Result<(), Status> {
        Ok(())
    }

    /// Changes the response head before it goes out. With `end`, the head
    /// is the whole response (Trailers-Only: the status is in its headers).
    fn response_head(&mut self, head: &mut http::response::Parts, end: bool);

    /// Turns gRPC-framed response bytes into the body's shape.
    fn response_data(&mut self, data: Bytes) -> Bytes;

    /// Turns the call's trailers into the last piece of the body.
    fn response_trailers(&mut self, trailers: HeaderMap) -> Bytes;
}

/// The server's adapter, in a config that is `Debug` and `Clone`.
#[derive(Clone)]
pub(crate) struct Adapter(pub(crate) Rc<dyn HttpAdapter>);

impl fmt::Debug for Adapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HttpAdapter")
    }
}

/// What becomes of a request once the adapter has seen it.
pub(crate) enum Adapted<S> {
    /// A call: its stream, translated or not.
    Call(AdaptedStream<S>),
    /// The adapter answered it.
    Answered,
}

/// Runs `adapter` (if any) on `head`; a [`Adapt::Respond`] answer goes out
/// on `stream` here.
pub(crate) fn adapt<S: ServerStream>(
    adapter: Option<&Adapter>,
    head: &mut http::request::Parts,
    mut stream: S,
) -> Adapted<S> {
    // Whatever the adapter makes of the method, a `HEAD` gets no body.
    let head_only = head.method == Method::HEAD;
    let decision = match adapter {
        Some(adapter) => adapter.0.adapt(head),
        None => Adapt::Pass,
    };
    match decision {
        Adapt::Pass => Adapted::Call(AdaptedStream::plain(stream)),
        Adapt::Translate(translator) => {
            Adapted::Call(AdaptedStream::translated(stream, translator))
        }
        Adapt::Respond(response) => {
            respond(&mut stream, response, head_only);
            Adapted::Answered
        }
    }
}

/// Sends `response` on `stream`, its head saying how long its body is;
/// with `head_only` (a `HEAD` request), without the body.
fn respond<S: ServerStream>(stream: &mut S, response: Response<Bytes>, head_only: bool) {
    let (mut head, mut body) = response.into_parts();
    if has_no_body(head.status) {
        head.headers.remove(CONTENT_LENGTH);
        body = Bytes::new();
    } else if !body.is_empty() {
        head.headers
            .insert(CONTENT_LENGTH, HeaderValue::from(body.len()));
    }
    let _ = stream.send_response(Response::from_parts(head, ()), body, head_only);
}

/// Whether a response with `status` has neither a body nor a length: 1xx,
/// 204 and 304.
pub(crate) fn has_no_body(status: StatusCode) -> bool {
    status.is_informational()
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
}

/// A call's stream behind an adapter: plain, or with its bodies translated.
pub(crate) struct AdaptedStream<S> {
    inner: S,
    translator: Option<Box<dyn BodyTranslator>>,
    /// The request body ended (and the translator heard of it).
    request_ended: bool,
    /// Whether the response head went out, and the response ended.
    head_sent: bool,
    done: bool,
}

impl<S> AdaptedStream<S> {
    fn plain(inner: S) -> Self {
        AdaptedStream {
            inner,
            translator: None,
            request_ended: false,
            head_sent: false,
            done: false,
        }
    }

    fn translated(inner: S, translator: Box<dyn BodyTranslator>) -> Self {
        AdaptedStream {
            translator: Some(translator),
            ..AdaptedStream::plain(inner)
        }
    }

    /// Whether the bodies are translated.
    #[cfg_attr(not(feature = "http1"), allow(dead_code))]
    pub(crate) fn is_translated(&self) -> bool {
        self.translator.is_some()
    }
}

impl<S: ServerStream> AdaptedStream<S> {
    /// The request couldn't be translated: the call ends with `status` on
    /// the wire, and the call above sees the client gone.
    fn fail_request(&mut self, status: &Status) -> StreamGone {
        tracing::debug!(%status, "request body could not be translated");
        if self.done {
            return StreamGone;
        }
        let mut trailers = HeaderMap::new();
        if self.head_sent {
            let _ = status.add_header(&mut trailers);
            let _ = self.send_trailers(trailers);
        } else {
            let content_type = HeaderValue::from_static("application/grpc");
            let answer = super::trailers_only(StatusCode::OK, content_type, &mut trailers, status);
            let _ = self.send_headers(answer, true);
        }
        self.done = true;
        StreamGone
    }
}

impl<S: ServerStream> ServerStream for AdaptedStream<S> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let Some(translator) = &mut self.translator else {
            return self.inner.poll_data(cx);
        };
        loop {
            if self.request_ended {
                return Poll::Ready(None);
            }
            let failed = match ready!(self.inner.poll_data(cx)) {
                Some(Err(gone)) => return Poll::Ready(Some(Err(gone))),
                Some(Ok(data)) => {
                    // The window is the transport's: given back at once, as
                    // the translated bytes don't match it.
                    self.inner.release_capacity(data.len());
                    match translator.request_data(data) {
                        Ok(data) if data.is_empty() => continue,
                        Ok(data) => return Poll::Ready(Some(Ok(data))),
                        Err(status) => status,
                    }
                }
                None => {
                    self.request_ended = true;
                    match translator.request_end() {
                        Ok(()) => return Poll::Ready(None),
                        Err(status) => status,
                    }
                }
            };
            return Poll::Ready(Some(Err(self.fail_request(&failed))));
        }
    }

    fn release_capacity(&mut self, n: usize) {
        if self.translator.is_none() {
            self.inner.release_capacity(n);
        }
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_reset(cx)
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        if self.done {
            return Err(StreamGone);
        }
        let head = match &mut self.translator {
            Some(translator) => {
                let (mut parts, ()) = head.into_parts();
                translator.response_head(&mut parts, end);
                Response::from_parts(parts, ())
            }
            None => head,
        };
        self.head_sent = true;
        self.done = end;
        self.inner.send_headers(head, end)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        if self.done {
            return Poll::Ready(Err(StreamGone));
        }
        self.inner.poll_capacity(cx, len)
    }

    fn send_data(&mut self, mut chunk: Chunk) -> Result<(), StreamGone> {
        if self.done {
            return Err(StreamGone);
        }
        match &mut self.translator {
            Some(translator) => {
                let data = chunk.copy_to_bytes(chunk.remaining());
                self.inner
                    .send_data(Chunk::raw(translator.response_data(data)))
            }
            None => self.inner.send_data(chunk),
        }
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        if self.done {
            return Err(StreamGone);
        }
        self.done = true;
        match &mut self.translator {
            Some(translator) => {
                let last = translator.response_trailers(trailers);
                self.inner.send_data(Chunk::raw(last))?;
                self.inner.finish_body()
            }
            None => self.inner.send_trailers(trailers),
        }
    }

    fn send_response(
        &mut self,
        head: Response<()>,
        body: Bytes,
        head_only: bool,
    ) -> Result<(), StreamGone> {
        if self.done {
            return Err(StreamGone);
        }
        if self.translator.is_some() {
            // Translated bodies go out piece by piece, as a call's do.
            return send_in_parts(self, head, body, head_only);
        }
        self.head_sent = true;
        self.done = true;
        self.inner.send_response(head, body, head_only)
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.done = true;
        self.inner.finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        self.inner.peer_header_limit()
    }

    fn reset(&mut self, code: u32) {
        self.done = true;
        self.inner.reset(code);
    }

    fn receive_window(&self) -> usize {
        // A translated body gives its window back as it arrives: it keeps
        // none of its own.
        match self.translator {
            Some(_) => 0,
            None => self.inner.receive_window(),
        }
    }

    fn read_ahead(&self) -> Option<&ReadAhead> {
        self.inner.read_ahead()
    }

    fn read_ahead_mut(&mut self) -> Option<&mut ReadAhead> {
        self.inner.read_ahead_mut()
    }

    fn take_read_ahead(&mut self) -> Option<ReadAhead> {
        self.inner.take_read_ahead()
    }
}

#[cfg(test)]
mod tests;
