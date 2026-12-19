//! Errors of setting up and running the transport. RPC failures are
//! `Status`, never this.

use std::io;

/// A setup or transport failure: binding, accepting, a connection's HTTP/2.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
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
    /// Another I/O failure.
    #[error(transparent)]
    Io(#[from] io::Error),
}
