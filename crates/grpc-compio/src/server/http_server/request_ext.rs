//! [`HttpRequestExt`]: what the connection knows of an HTTP request's
//! client.

use std::net::SocketAddr;

use crate::request::Connection;

/// What an [`HttpServer`](super::HttpServer) knows of a request's client,
/// read from the request: its address, how its connection is secured, and
/// its TLS certificates. They are what a gRPC
/// [`Request`](crate::Request) gives for a call.
///
/// Implemented for every `http::Request`, and for nothing else. On a
/// request no server handled, each method returns `None`.
///
/// ```
/// use grpc_compio::server::{HttpBody, HttpRequestExt};
/// use http::{Request, Response};
///
/// async fn whoami(request: Request<HttpBody>) -> Response<HttpBody> {
///     let peer = request.remote_addr().map(|addr| addr.to_string());
///     Response::new(HttpBody::from(peer.unwrap_or_default()))
/// }
/// ```
pub trait HttpRequestExt: sealed::Sealed {
    /// The client's address on the connection the request arrived on.
    /// `None` on connections without a socket address, such as Unix
    /// sockets and in-process transports.
    fn remote_addr(&self) -> Option<SocketAddr>;

    /// The server's own address on that connection, `None` as for
    /// [`remote_addr`](Self::remote_addr).
    fn local_addr(&self) -> Option<SocketAddr>;

    /// How the connection is secured: plaintext, TLS or local credentials.
    fn auth_info(&self) -> Option<crate::credentials::AuthInfo>;

    /// On a TLS server, the certificate chain the client presented, leaf
    /// first; `None` on plaintext connections and when the client sent
    /// none (a client CA must be configured for the server to ask).
    #[cfg(feature = "tls")]
    fn peer_certs(&self) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>>;
}

mod sealed {
    pub trait Sealed {}

    impl<T> Sealed for http::Request<T> {}
}

impl<T> HttpRequestExt for http::Request<T> {
    fn remote_addr(&self) -> Option<SocketAddr> {
        Connection(self.extensions()).remote_addr()
    }

    fn local_addr(&self) -> Option<SocketAddr> {
        Connection(self.extensions()).local_addr()
    }

    fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        Connection(self.extensions()).auth_info()
    }

    #[cfg(feature = "tls")]
    fn peer_certs(&self) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        Connection(self.extensions()).peer_certs()
    }
}
