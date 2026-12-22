//! Errors of setting up and running the transport. RPC failures are
//! `Status`, never this.

use std::io;

/// A setup or transport failure: binding, accepting, a connection's HTTP/2.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum Error {
    /// Binding or configuring a socket failed.
    #[error("failed to bind {addr}: {source}")]
    Bind {
        /// The address that couldn't be bound.
        addr: std::net::SocketAddr,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// Accepting connections failed in a way that doesn't clear up.
    #[error("failed to accept connections: {0}")]
    Accept(#[source] io::Error),
    /// An endpoint URI that can't be used.
    #[error("invalid endpoint: {0}")]
    InvalidUri(String),
    /// Connecting to a server failed.
    #[error("failed to connect: {0}")]
    Connect(#[source] crate::Status),
    /// A TLS setting that can't be used: a certificate or key that doesn't
    /// parse, or a missing identity.
    #[cfg(feature = "tls")]
    #[error("invalid TLS configuration: {0}")]
    Tls(String),
    /// Settings that can't be used together, found before anything is
    /// bound or dialed: for example `Server::route_by` on a
    /// server without slots, or TLS and a handshaker on one endpoint. The message
    /// says which.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// Another I/O failure.
    #[error(transparent)]
    Io(#[from] io::Error),
}
