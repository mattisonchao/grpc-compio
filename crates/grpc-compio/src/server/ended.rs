//! How the end of a connection is logged. A connection the server ended
//! for an error (the client broke the protocol, or the server closed it
//! with an error code) is a warning, once, naming the client: the client
//! often can't tell why, since neither HTTP/2's GOAWAY nor HTTP/3's close
//! says (#244). A client that went away, and a clean close, stay at debug.

use std::net::SocketAddr;

/// Whether `error`, which ended an HTTP/2 connection, was raised by this
/// side: a protocol error h2 found, or a GOAWAY the server sent with an
/// error code. Not the client's GOAWAY or reset, and not I/O.
pub(crate) fn h2_raised_here(error: &h2::Error) -> bool {
    !error.is_remote()
        && !error.is_io()
        && error
            .reason()
            .is_none_or(|reason| reason != h2::Reason::NO_ERROR)
}

/// Logs the end of an HTTP/2 connection by `error`.
pub(crate) fn h2(remote: Option<SocketAddr>, error: &h2::Error) {
    let peer = remote.map(tracing::field::display);
    if h2_raised_here(error) {
        let code = error.reason().map(tracing::field::debug);
        tracing::warn!(peer, code, %error, "HTTP/2 connection closed for an error");
    } else {
        tracing::debug!(peer, reason = %error, "connection closed");
    }
}

/// Logs the end of an HTTP/3 connection by `error`: a warning when this
/// side closed it with an error code (h3 found the client breaking the
/// protocol).
#[cfg(feature = "http3")]
pub(crate) fn h3(remote: SocketAddr, error: &compio::quic::h3::error::ConnectionError) {
    use compio::quic::h3::error::{Code, ConnectionError, LocalError};
    match error {
        ConnectionError::Local {
            error: LocalError::Application { code, reason, .. },
            ..
        } if *code != Code::H3_NO_ERROR => {
            tracing::warn!(peer = %remote, ?code, reason, "HTTP/3 connection closed for an error");
        }
        _ => tracing::debug!(%remote, %error, "HTTP/3 connection ended"),
    }
}

/// Logs the end of an HTTP/1.1 connection by `error`: a warning when the
/// client's request couldn't be parsed (hyper answered it 400 or 431 and
/// closed the connection).
#[cfg(feature = "http1")]
pub(crate) fn http1(remote: Option<SocketAddr>, error: &hyper::Error) {
    let peer = remote.map(tracing::field::display);
    if error.is_parse() {
        tracing::warn!(peer, %error, "HTTP/1.1 connection closed for an error");
    } else {
        tracing::debug!(peer, %error, "HTTP/1.1 connection ended");
    }
}

#[cfg(test)]
mod tests;
