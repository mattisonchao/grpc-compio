/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */
// Adapted from tonic 0.14.11 src/response.rs for grpc-compio.

use http::Extensions;

use crate::metadata::MetadataMap;

/// A gRPC response and metadata from an RPC call.
#[derive(Debug)]
pub struct Response<T> {
    metadata: MetadataMap,
    message: T,
    extensions: Extensions,
}

impl<T> Response<T> {
    /// Create a new gRPC response.
    ///
    /// ```rust
    /// # use grpc_compio::Response;
    /// # pub struct HelloReply {
    /// #   pub message: String,
    /// # }
    /// # let name = "";
    /// Response::new(HelloReply {
    ///     message: format!("Hello, {}!", name).into(),
    /// });
    /// ```
    pub fn new(message: T) -> Self {
        Response {
            metadata: MetadataMap::new(),
            message,
            extensions: Extensions::new(),
        }
    }

    /// Get a immutable reference to `T`.
    pub fn get_ref(&self) -> &T {
        &self.message
    }

    /// Get a mutable reference to the message
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.message
    }

    /// Get a reference to the custom response metadata.
    pub fn metadata(&self) -> &MetadataMap {
        &self.metadata
    }

    /// Get a mutable reference to the response metadata.
    pub fn metadata_mut(&mut self) -> &mut MetadataMap {
        &mut self.metadata
    }

    /// Consumes `self`, returning the message
    pub fn into_inner(self) -> T {
        self.message
    }

    /// Consumes `self` returning the parts of the response.
    pub fn into_parts(self) -> (MetadataMap, T, Extensions) {
        (self.metadata, self.message, self.extensions)
    }

    /// Create a new gRPC response from metadata, message and extensions.
    pub fn from_parts(metadata: MetadataMap, message: T, extensions: Extensions) -> Self {
        Self {
            metadata,
            message,
            extensions,
        }
    }

    pub(crate) fn from_http(res: http::Response<T>) -> Self {
        let (head, message) = res.into_parts();
        Response {
            metadata: MetadataMap::from_headers(head.headers),
            message,
            extensions: head.extensions,
        }
    }

    pub(crate) fn into_http(self) -> http::Response<T> {
        let mut res = http::Response::new(self.message);

        *res.version_mut() = http::Version::HTTP_2;
        *res.headers_mut() = self.metadata.into_sanitized_headers();
        *res.extensions_mut() = self.extensions;

        res
    }

    #[doc(hidden)]
    pub fn map<F, U>(self, f: F) -> Response<U>
    where
        F: FnOnce(T) -> U,
    {
        let message = f(self.message);
        Response {
            metadata: self.metadata,
            message,
            extensions: self.extensions,
        }
    }

    /// The trailing metadata: sent after the last message, next to
    /// `grpc-status`.
    ///
    /// On the server, a handler sets them with [`set_trailers`] or
    /// [`trailers_mut`]; [`server::Grpc`] (and so every generated server)
    /// sends them in the trailers when the call ends with `Ok`, as
    /// `grpc.SetTrailer` does in grpc-go. If the call fails instead, the
    /// error [`Status`]'s own metadata goes out and these are dropped. A
    /// streaming handler that only knows its trailers once its stream ends
    /// can also end the stream with an `Ok` status that carries them:
    /// `Err(Status::with_metadata(Code::Ok, "", trailers))`.
    ///
    /// On the client, a call whose response isn't a stream fills these from
    /// the trailers it received, without `grpc-status` and `grpc-message`,
    /// and, as tonic does, also merges them into [`metadata`]. A streaming
    /// response's trailers come from [`Streaming::trailers`] once its
    /// messages have ended.
    ///
    /// `None` when none were set or received.
    ///
    /// ```rust
    /// # use grpc_compio::Response;
    /// let mut response = Response::new(());
    /// response.trailers_mut().insert("x-checksum", "abc".parse().unwrap());
    /// assert_eq!(response.trailers().unwrap().get("x-checksum").unwrap(), "abc");
    /// ```
    ///
    /// [`set_trailers`]: Response::set_trailers
    /// [`trailers_mut`]: Response::trailers_mut
    /// [`metadata`]: Response::metadata
    /// [`server::Grpc`]: crate::server::Grpc
    /// [`Status`]: crate::Status
    /// [`Streaming::trailers`]: crate::codec::Streaming::trailers
    pub fn trailers(&self) -> Option<&MetadataMap> {
        self.extensions.get::<Trailers>().map(|t| &t.0)
    }

    /// A mutable reference to the trailing metadata, empty if none was set.
    /// See [`trailers`](Response::trailers).
    pub fn trailers_mut(&mut self) -> &mut MetadataMap {
        &mut self.extensions.get_or_insert_default::<Trailers>().0
    }

    /// Sets the trailing metadata, replacing any set before. See
    /// [`trailers`](Response::trailers).
    pub fn set_trailers(&mut self, trailers: MetadataMap) {
        self.extensions.insert(Trailers(trailers));
    }

    /// Returns a reference to the associated extensions.
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Returns a mutable reference to the associated extensions.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// Disables compression of this response's message, even when the
    /// server compresses its responses.
    ///
    /// As in tonic, this applies to the responses of unary and
    /// client-streaming methods: the messages of a response stream are
    /// compressed as the server is configured.
    pub fn disable_compression(&mut self) {
        self.extensions
            .insert(crate::codec::SingleMessageCompressionOverride::Disable);
    }
}

/// The trailing metadata of a [`Response`], kept in its extensions so that
/// it survives [`Response::into_parts`] and [`Response::from_parts`].
#[derive(Debug, Clone, Default)]
struct Trailers(MetadataMap);

/// Takes the trailing metadata out of a response's `extensions`.
pub(crate) fn take_trailers(extensions: &mut Extensions) -> Option<MetadataMap> {
    extensions.remove::<Trailers>().map(|t| t.0)
}

impl<T> From<T> for Response<T> {
    fn from(inner: T) -> Self {
        Response::new(inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{MetadataKey, MetadataValue};

    #[test]
    fn reserved_headers_are_excluded() {
        let mut r = Response::new(1);

        for header in &MetadataMap::GRPC_RESERVED_HEADERS {
            r.metadata_mut().insert(
                MetadataKey::unchecked_from_header_name(header.clone()),
                MetadataValue::from_static("invalid"),
            );
        }

        let http_response = r.into_http();
        assert!(http_response.headers().is_empty());
    }
}
