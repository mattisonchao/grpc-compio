use std::net::SocketAddr;

use http::Extensions;

use crate::metadata::MetadataMap;

/// The reply to an RPC: one message (or a message stream) plus the metadata
/// sent with it in the response headers.
///
/// A handler returns one of these, and a client call yields one.
#[derive(Debug)]
pub struct Response<T> {
    metadata: MetadataMap,
    message: T,
    extensions: Extensions,
}

impl<T> Response<T> {
    /// Wraps `message` with empty metadata and no extensions.
    ///
    /// ```rust
    /// # use grpc_compio::Response;
    /// struct Pong {
    ///     seq: u64,
    /// }
    ///
    /// let reply = Response::new(Pong { seq: 7 });
    /// assert_eq!(reply.get_ref().seq, 7);
    /// ```
    pub fn new(message: T) -> Self {
        Self::from_parts(MetadataMap::new(), message, Extensions::new())
    }

    /// Borrows the message.
    pub fn get_ref(&self) -> &T {
        &self.message
    }

    /// Borrows the message mutably.
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.message
    }

    /// The metadata carried in the response headers.
    pub fn metadata(&self) -> &MetadataMap {
        &self.metadata
    }

    /// Mutable access to the response metadata, for adding custom headers.
    pub fn metadata_mut(&mut self) -> &mut MetadataMap {
        &mut self.metadata
    }

    /// Drops the metadata and extensions and returns the message.
    pub fn into_inner(self) -> T {
        self.message
    }

    /// Splits the response into metadata, message and extensions.
    pub fn into_parts(self) -> (MetadataMap, T, Extensions) {
        let Response {
            metadata,
            message,
            extensions,
        } = self;
        (metadata, message, extensions)
    }

    /// Reassembles a response from the pieces [`into_parts`] returns.
    ///
    /// [`into_parts`]: Response::into_parts
    pub fn from_parts(metadata: MetadataMap, message: T, extensions: Extensions) -> Self {
        Response {
            metadata,
            message,
            extensions,
        }
    }

    /// Converts the head of an HTTP response into gRPC metadata and
    /// extensions, keeping its body as the message.
    #[cfg(test)]
    pub(crate) fn from_http(response: http::Response<T>) -> Self {
        let (parts, body) = response.into_parts();
        Self::from_parts(
            MetadataMap::from_headers(parts.headers),
            body,
            parts.extensions,
        )
    }

    /// Builds the HTTP/2 response for this reply. Headers the protocol sets
    /// itself (`te`, `content-type`, `grpc-status`, `grpc-message` and
    /// `grpc-message-type`) are dropped from the user's metadata first.
    #[cfg(test)]
    pub(crate) fn into_http(self) -> http::Response<T> {
        let (metadata, message, extensions) = self.into_parts();
        let (mut parts, ()) = http::Response::new(()).into_parts();
        parts.version = http::Version::HTTP_2;
        parts.headers = metadata.into_sanitized_headers();
        parts.extensions = extensions;
        http::Response::from_parts(parts, message)
    }

    /// Replaces the message with `f(message)`, keeping metadata and
    /// extensions.
    #[doc(hidden)]
    pub fn map<F, U>(self, f: F) -> Response<U>
    where
        F: FnOnce(T) -> U,
    {
        let (metadata, message, extensions) = self.into_parts();
        Response::from_parts(metadata, f(message), extensions)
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
    /// and also merges them into [`metadata`], so headers and trailers can be
    /// read in one place. A streaming response's trailers come from
    /// [`Streaming::trailers`] once its messages have ended.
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

    /// On the client, the address of the server that answered the call,
    /// when its connection has one: TCP and QUIC connections do, Unix
    /// sockets and in-process ones don't. As grpc-go's `grpc.Peer` call
    /// option. `None` on the server: see [`Request::remote_addr`].
    ///
    /// [`Request::remote_addr`]: crate::Request::remote_addr
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.extensions.get::<RemoteAddr>().map(|a| a.0)
    }

    /// On the client over TLS, the certificate chain the server that
    /// answered presented, leaf first. `None` on plaintext connections and
    /// on the server: see [`Request::peer_certs`].
    ///
    /// [`Request::peer_certs`]: crate::Request::peer_certs
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        self.extensions.get::<ServerCerts>().map(|c| c.0.clone())
    }

    /// Typed values attached to this response.
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Mutable access to the attached typed values.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// Sends this reply's message uncompressed even if the server is set up
    /// to compress responses.
    ///
    /// Only the single message of a unary or client-streaming method is
    /// affected. Messages in a server stream use the server's setting.
    pub fn disable_compression(&mut self) {
        use crate::codec::SingleMessageCompressionOverride as Override;
        self.extensions.insert(Override::Disable);
    }

    /// Server side: compresses this call's response messages with the
    /// algorithm `level` picks (see
    /// [`CompressionLevel`](crate::codec::CompressionLevel)) among those the
    /// service sends with and the client accepts. Replaces the service's
    /// `send_compressed` choice and the server's
    /// `default_compression_level`. As gRPC C++'s
    /// `ServerContext::set_compression_level`.
    pub fn set_compression_level(&mut self, level: crate::codec::CompressionLevel) {
        use crate::codec::compression::CallCompression;
        self.extensions.insert(CallCompression::Level(level));
    }
}

/// The trailing metadata of a [`Response`], kept in its extensions so that
/// it survives [`Response::into_parts`] and [`Response::from_parts`].
#[derive(Debug, Clone, Default)]
struct Trailers(MetadataMap);

/// The server a client call went to, in a [`Response`]'s extensions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RemoteAddr(pub(crate) SocketAddr);

/// The certificates of the server a client call went to, in a
/// [`Response`]'s extensions.
#[cfg(feature = "tls")]
#[derive(Debug, Clone)]
pub(crate) struct ServerCerts(pub(crate) crate::transport::tls::PeerCerts);

/// Takes the trailing metadata out of a response's `extensions`.
#[cfg(feature = "server")]
pub(crate) fn take_trailers(extensions: &mut Extensions) -> Option<MetadataMap> {
    extensions.remove::<Trailers>().map(|t| t.0)
}

impl<T> From<T> for Response<T> {
    fn from(message: T) -> Self {
        Response::new(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::MetadataValue;

    #[derive(Clone, Debug, PartialEq)]
    struct Marker(&'static str);

    #[test]
    fn protocol_headers_never_leave_through_metadata() {
        let mut reply = Response::new(());
        let md = reply.metadata_mut();
        md.insert("grpc-status", MetadataValue::from_static("0"));
        md.insert("grpc-message", MetadataValue::from_static("spoofed"));
        md.insert("content-type", MetadataValue::from_static("text/plain"));
        md.insert("x-request-id", MetadataValue::from_static("abc"));

        let http = reply.into_http();
        assert_eq!(http.version(), http::Version::HTTP_2);
        let names: Vec<_> = http.headers().keys().map(|k| k.as_str()).collect();
        assert_eq!(names, ["x-request-id"]);
    }

    #[test]
    fn http_round_trip_keeps_headers_and_extensions() {
        let mut http = http::Response::new(41u32);
        http.headers_mut()
            .insert("x-shard", http::HeaderValue::from_static("eu-1"));
        http.extensions_mut().insert(Marker("kept"));

        let reply = Response::from_http(http).map(|n| n + 1);
        assert_eq!(reply.metadata().get("x-shard").unwrap(), "eu-1");
        assert_eq!(reply.extensions().get::<Marker>(), Some(&Marker("kept")));

        let (md, msg, ext) = reply.into_parts();
        assert_eq!(msg, 42);
        let rebuilt = Response::from_parts(md, msg, ext).into_http();
        assert_eq!(rebuilt.headers()["x-shard"], "eu-1");
        assert_eq!(rebuilt.extensions().get::<Marker>(), Some(&Marker("kept")));
    }

    #[test]
    fn disable_compression_records_an_override() {
        let mut reply = Response::from(5);
        assert!(reply.extensions().is_empty());
        reply.disable_compression();
        assert!(
            reply
                .extensions()
                .get::<crate::codec::SingleMessageCompressionOverride>()
                .is_some()
        );
    }
}
