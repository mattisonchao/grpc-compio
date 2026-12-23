//! Forwarding calls whose key another server owns
//! ([`Lookup::Remote`](crate::routing::Lookup::Remote)) to that server, for
//! clients that can't follow a redirect ([`RemoteCalls`]).
//!
//! The slot that holds the call opens a stream to the target with a client
//! channel of its own, pooled per target ([`pool`]), and relays the call
//! both ways unread ([`relay`]): the request head as it came, with the
//! deadline's time left and the target slot as a steered connection, then
//! the request and response bodies piece by piece, each piece going on only
//! when the other side has room for it, then the response's trailers. The
//! forwarded call carries [`FORWARDED`]; a server that gets such a call for
//! a key it doesn't own redirects it, never forwards it again.

use std::time::Instant;

use http::request::Parts;
use http::uri::{Authority, PathAndQuery, Scheme};
use http::{HeaderMap, HeaderValue, Method, Request, Uri, header};

use crate::routing::RemoteTarget;
use crate::server::redirect::refuse;
use crate::server::shutdown::Watch;
use crate::server::stream::ServerStream;

pub(crate) use self::pool::{EndpointFn, Pool};

/// The request header that marks a forwarded call.
pub(crate) const FORWARDED: &str = "grpc-compio-forwarded";

/// What a server does with a call whose key another server owns
/// ([`Lookup::Remote`](crate::routing::Lookup::Remote)): see
/// [`Server::remote_calls`](crate::server::Server::remote_calls).
///
/// The server decides per call. A call it forwarded is never forwarded
/// again by the server it reached: if that server doesn't own the key
/// either, it redirects the call, and the redirect comes back to the client
/// unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum RemoteCalls {
    /// Redirects every such call: it ends `UNAVAILABLE`, unread, with
    /// trailers naming the target. The behavior without the setting.
    Redirect,
    /// Forwards every such call to the target, whose answer comes back as
    /// the call's own.
    Forward,
    /// Redirects the calls of clients that follow redirects (they send
    /// `grpc-compio-redirect: 1`), and forwards the others. The default.
    #[default]
    Auto,
}

impl RemoteCalls {
    /// Whether a call with request `headers` is forwarded.
    pub(crate) fn forwards(self, headers: &HeaderMap) -> bool {
        match self {
            RemoteCalls::Redirect => false,
            RemoteCalls::Forward => true,
            RemoteCalls::Auto => !crate::routing::follows_redirects(headers),
        }
    }
}

/// Whether a call with request `headers` was forwarded to this server.
pub(crate) fn was_forwarded(headers: &HeaderMap) -> bool {
    headers.contains_key(FORWARDED)
}

/// Forwards the call with `head` and `stream` to `target`, through `pool`,
/// and relays it until it ends there, the client goes, its deadline passes
/// or `stop` fires. A target that can't be reached fails it `UNAVAILABLE`.
#[allow(
    clippy::too_many_arguments,
    reason = "a call's parts and where it goes"
)]
pub(crate) async fn forward<S: ServerStream>(
    pool: &Pool,
    endpoint: Option<&EndpointFn>,
    head: Parts,
    mut stream: S,
    content_type: &HeaderValue,
    deadline: Option<Instant>,
    target: RemoteTarget,
    stop: Watch,
) {
    let channels = match pool.channels(&target, endpoint) {
        Ok(channels) => channels,
        Err(status) => return refuse(&mut stream, content_type, &status),
    };
    let request = || forwarded_head(&head, target.addr(), channels.scheme.clone());
    let opening = async {
        if let Some(steered) = &channels.steered {
            match steered.open_forwarded(request(), deadline).await {
                Err(status) if status.code() == crate::Code::Unavailable => {
                    tracing::debug!(%status, "steered connection to the target unavailable");
                }
                opened => return opened,
            }
        }
        channels.base.open_forwarded(request(), deadline).await
    };
    let opened = relay::until_gone(&mut stream, &stop, opening).await;
    let upstream = match opened {
        Some(Ok(upstream)) => upstream,
        Some(Err(status)) => return refuse(&mut stream, content_type, &status),
        // The client went, or the server stopped, first.
        None => return,
    };
    relay::Relay::new(stream, upstream, content_type.clone())
        .run(deadline, stop)
        .await;
}

/// The hop-by-hop headers, and those the forwarding server sets anew.
const NOT_FORWARDED: [&str; 8] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "grpc-timeout",
];

/// The head of the forwarded call: the client's, to `authority` over
/// `scheme`, marked [`FORWARDED`]. Its `grpc-timeout` is set as it opens.
pub(crate) fn forwarded_head(head: &Parts, authority: &Authority, scheme: Scheme) -> Request<()> {
    let mut uri = http::uri::Parts::default();
    uri.scheme = Some(scheme);
    uri.authority = Some(authority.clone());
    uri.path_and_query = Some(
        head.uri
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/")),
    );
    let mut request = Request::new(());
    *request.method_mut() = Method::POST;
    // Every part is valid already, from a valid URI and an authority.
    *request.uri_mut() = Uri::from_parts(uri).unwrap_or_else(|_| head.uri.clone());
    let headers = request.headers_mut();
    *headers = head.headers.clone();
    for name in NOT_FORWARDED {
        headers.remove(name);
    }
    headers.insert(header::TE, HeaderValue::from_static("trailers"));
    headers.insert(FORWARDED, HeaderValue::from_static("1"));
    request
}

mod pool;
mod relay;

#[cfg(test)]
mod tests;
