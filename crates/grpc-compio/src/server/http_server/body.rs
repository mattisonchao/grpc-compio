//! [`HttpBody`]: the body of a request or a response of an
//! [`HttpServer`](super::HttpServer).

use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::Body;
use hyper::body::Incoming;

use crate::BoxError;
use crate::server::http1::Exchanges;

/// The body of a request to an [`HttpService`](super::HttpService), or of
/// its response.
///
/// A request's body comes off the connection as the service reads it:
/// piece by piece with [`data`](Self::data), or whole with
/// [`collect`](Self::collect) and a size limit. A response's is made from
/// bytes: `Bytes`, `String`, `&'static str` or `Vec<u8>`, or
/// [`empty`](Self::empty). It is not `Send`.
#[derive(Default)]
pub struct HttpBody(Inner);

enum Inner {
    /// Bytes given whole; empty once read.
    Full(Bytes),
    /// A request's body, as it arrives.
    Received(Received),
}

impl Default for Inner {
    fn default() -> Self {
        Inner::Full(Bytes::new())
    }
}

/// A request body from hyper. What the service leaves of it, the
/// connection reads past.
struct Received {
    /// `None` once it has ended.
    body: Option<Incoming>,
    exchanges: Exchanges,
}

impl Drop for Received {
    fn drop(&mut self) {
        if let Some(body) = self.body.take()
            && !body.is_end_stream()
        {
            self.exchanges.read_past(body);
        }
    }
}

/// Why a body couldn't be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum HttpBodyError {
    /// The body is longer than the limit [`HttpBody::collect`] was given.
    #[error("the body is longer than its limit of {limit} bytes")]
    #[non_exhaustive]
    TooLarge {
        /// The limit, in bytes.
        limit: usize,
    },
    /// The connection failed or closed, or the body was malformed.
    #[error("the body could not be read: {0}")]
    Read(#[source] BoxError),
}

impl HttpBody {
    /// A body with nothing in it.
    pub fn empty() -> Self {
        HttpBody::default()
    }

    /// A request's body, arriving on the connection with `exchanges`.
    pub(super) fn received(body: Incoming, exchanges: Exchanges) -> Self {
        HttpBody(Inner::Received(Received {
            body: Some(body),
            exchanges,
        }))
    }

    /// The next piece of the body; `None` once it has all been read.
    pub async fn data(&mut self) -> Option<Result<Bytes, HttpBodyError>> {
        poll_fn(|cx| self.poll_data(cx)).await
    }

    /// The whole body, if it is at most `limit` bytes. A body that says
    /// its length up front fails at once when it is over; others when they
    /// get past the limit. The server reads past what is left of it.
    ///
    /// # Errors
    ///
    /// [`HttpBodyError::TooLarge`] past `limit`; [`HttpBodyError::Read`]
    /// if the body can't be read.
    pub async fn collect(mut self, limit: usize) -> Result<Bytes, HttpBodyError> {
        if self.size_hint().is_some_and(|len| len > limit as u64) {
            return Err(HttpBodyError::TooLarge { limit });
        }
        let mut pieces: Vec<Bytes> = Vec::new();
        let mut len = 0;
        while let Some(piece) = self.data().await {
            let piece = piece?;
            len += piece.len();
            if len > limit {
                return Err(HttpBodyError::TooLarge { limit });
            }
            pieces.push(piece);
        }
        // One piece, as a body of bytes or a short request has, is not copied.
        Ok(match pieces.len() {
            0 => Bytes::new(),
            1 => pieces.pop().expect("one piece"),
            _ => Bytes::from(pieces.concat()),
        })
    }

    /// How many bytes are left to read, when that is known: for a body of
    /// bytes, and for a request that said its `content-length`.
    pub fn size_hint(&self) -> Option<u64> {
        match &self.0 {
            Inner::Full(bytes) => Some(bytes.len() as u64),
            Inner::Received(received) => match &received.body {
                Some(body) => body.size_hint().exact(),
                None => Some(0),
            },
        }
    }

    /// Whether it has ended: nothing is left to read.
    pub(super) fn is_end_stream(&self) -> bool {
        match &self.0 {
            Inner::Full(bytes) => bytes.is_empty(),
            Inner::Received(received) => received.body.as_ref().is_none_or(Body::is_end_stream),
        }
    }

    pub(super) fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, HttpBodyError>>> {
        let received = match &mut self.0 {
            Inner::Full(bytes) if bytes.is_empty() => return Poll::Ready(None),
            Inner::Full(bytes) => return Poll::Ready(Some(Ok(std::mem::take(bytes)))),
            Inner::Received(received) => received,
        };
        loop {
            let Some(body) = &mut received.body else {
                return Poll::Ready(None);
            };
            match std::task::ready!(Pin::new(body).poll_frame(cx)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) if !data.is_empty() => return Poll::Ready(Some(Ok(data))),
                    // Empty pieces, and trailers, are skipped.
                    Ok(_) | Err(_) => {}
                },
                Some(Err(error)) => {
                    received.body = None;
                    return Poll::Ready(Some(Err(HttpBodyError::Read(error.into()))));
                }
                None => {
                    received.body = None;
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl fmt::Debug for HttpBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Inner::Full(bytes) => f.debug_tuple("HttpBody").field(&bytes.len()).finish(),
            Inner::Received(_) => f.write_str("HttpBody(received)"),
        }
    }
}

impl From<Bytes> for HttpBody {
    fn from(bytes: Bytes) -> Self {
        HttpBody(Inner::Full(bytes))
    }
}

impl From<String> for HttpBody {
    fn from(text: String) -> Self {
        Bytes::from(text).into()
    }
}

impl From<&'static str> for HttpBody {
    fn from(text: &'static str) -> Self {
        Bytes::from_static(text.as_bytes()).into()
    }
}

impl From<Vec<u8>> for HttpBody {
    fn from(bytes: Vec<u8>) -> Self {
        Bytes::from(bytes).into()
    }
}

#[cfg(test)]
mod tests;
