//! Routing a call: which key it is for.

use std::fmt;

use crate::Status;
use crate::metadata::MetadataMap;

/// The response header in which a server that routes calls names the slot
/// owning the call's key (decimal), and from which a slot-aware channel
/// learns it.
pub(crate) const OWNER_SLOT: &str = "compio-owner-slot";

/// The key a call is for, such as a shard or a tenant: what a
/// [`Placement`](super::Placement) maps to the slot that owns it.
///
/// Build one from a number with `From<u64>`, or from a string or other
/// bytes with [`from_bytes`](Self::from_bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteKey(u64);

impl RouteKey {
    /// The key of `bytes`: their XXH3 64-bit hash with seed 0, so any
    /// language with an XXH3 implementation computes the same key.
    pub fn from_bytes(bytes: &[u8]) -> Self {
        RouteKey(xxhash_rust::xxh3::xxh3_64(bytes))
    }

    /// The key as a number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for RouteKey {
    fn from(key: u64) -> Self {
        RouteKey(key)
    }
}

impl From<RouteKey> for u64 {
    fn from(key: RouteKey) -> Self {
        key.0
    }
}

impl fmt::Display for RouteKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// What a [`Router`] decided for a call.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Route {
    /// The call is for this key: it runs on the slot the placement names.
    Key(RouteKey),
    /// The call is for no key: it runs on the slot that accepted it, and
    /// the placement isn't asked.
    Here,
    /// The call is refused with this status, on the slot that accepted it.
    /// Its handler doesn't run.
    Reject(Status),
    /// The call crosses the server's bridge (`Server::bridge`), unread, to
    /// the server at the bridge's other end, whose own router routes it.
    /// It fails `Unavailable` on a server without a bridge, over HTTP/3,
    /// and when it already crossed a bridge. A
    /// [`SlotAwareChannel`](crate::client::SlotAwareChannel) reads it as
    /// no key: the call goes on its ordinary connection.
    Bridge,
    /// The key is in the request message: the server reads the call's
    /// first request message, then asks the router again, with
    /// [`RouteRequest::message`] set. A router that answers `ReadMessage`
    /// again then fails the call `Internal`.
    ///
    /// The server reads only once the call filter, the server's check of
    /// who sends the call
    /// ([`Server::authenticate`](crate::server::Server::authenticate)) and
    /// the authorization policy let the call through (a policy reloaded
    /// while the call waits applies to later calls). The read waits within
    /// the call's deadline (`DeadlineExceeded`), or, for a call without one,
    /// the server's handshake timeout (`Server::handshake_timeout`, then
    /// `Cancelled`). That timeout is 120 s unless set (`None` keeps the
    /// default), so the wait is always bounded; `Duration::MAX` makes it
    /// unbounded in effect. A client reset or the server's shutdown also
    /// ends it. While it waits, the call counts as running on the slot
    /// (`LoadShed::concurrency_limit`), and what was read counts on the
    /// slot's memory budget until the call is placed.
    /// The message is checked as the call's handler checks it: its
    /// service's size limit and the encodings it accepts
    /// ([`Service::request_settings`](crate::server::Service::request_settings)),
    /// and its framing, with the same statuses. The handler then reads it
    /// as if nothing had happened, on whichever slot runs the call. For a
    /// stream, the first message routes the whole stream.
    ///
    /// When the placement then names another server
    /// ([`Lookup::Remote`](super::Lookup::Remote)), the call is redirected
    /// there unrun: the first message was read only to route it, the
    /// handler never ran and nothing past that message was read, so the
    /// client may still resend the call, whatever the method.
    ///
    /// A [`SlotAwareChannel`](crate::client::SlotAwareChannel) asks its
    /// router again with the message of a unary or server-streaming call;
    /// a client- or bidi-streaming call has no message when it opens, so
    /// it reads that as no key: the call goes to a seed, and the server
    /// routes it by its message.
    ReadMessage,
}

/// What a [`Router`] sees of a call: its headers, and its first request
/// message once the router asked for it ([`Route::ReadMessage`]).
///
/// Its fields are private, so later versions can tell routers more without
/// breaking them.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct RouteRequest<'a> {
    authority: Option<&'a str>,
    path: &'a str,
    metadata: &'a MetadataMap,
    message: Option<FirstMessage<'a>>,
}

/// A call's first request message, as a router sees it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FirstMessage<'a> {
    /// Without its prefix, decompressed; empty when it is missing.
    pub(crate) bytes: &'a [u8],
    /// The request ended without a message.
    pub(crate) missing: bool,
}

impl<'a> RouteRequest<'a> {
    /// A call to `path` on `authority`, with `metadata`.
    pub(crate) fn new(
        authority: Option<&'a str>,
        path: &'a str,
        metadata: &'a MetadataMap,
    ) -> Self {
        RouteRequest {
            authority,
            path,
            metadata,
            message: None,
        }
    }

    /// The same call, with its first request message read (`None`: not
    /// read).
    pub(crate) fn with_message(mut self, message: Option<FirstMessage<'a>>) -> Self {
        self.message = message;
        self
    }

    /// The call's authority. On a server, its `:authority` (or its `Host`
    /// header), as services added for one host match it; on a
    /// [`SlotAwareChannel`](crate::client::SlotAwareChannel), the authority
    /// its calls carry.
    pub fn authority(&self) -> Option<&'a str> {
        self.authority
    }

    /// The call's service, `package.Service` of `/package.Service/Method`;
    /// empty when the path has no such shape.
    pub fn service(&self) -> &'a str {
        self.path
            .strip_prefix('/')
            .and_then(|rest| rest.rsplit_once('/'))
            .map_or("", |(service, _)| service)
    }

    /// The call's whole method path, `/package.Service/Method`.
    pub fn path(&self) -> &'a str {
        self.path
    }

    /// The call's request metadata.
    pub fn metadata(&self) -> &'a MetadataMap {
        self.metadata
    }

    /// The call's first request message: its bytes without the gRPC
    /// message prefix, decompressed. `None` until the router has asked for
    /// it with [`Route::ReadMessage`]; a [`Placement`](super::Placement)
    /// that resolves the call's key sees it too.
    ///
    /// When the client ended the request without sending a message, it is
    /// empty, as an empty message is (a message whose fields all hold
    /// their defaults encodes to no bytes): [`message_missing`] tells the
    /// two apart.
    ///
    /// [`message_missing`]: Self::message_missing
    pub fn message(&self) -> Option<&'a [u8]> {
        self.message.map(|message| message.bytes)
    }

    /// Whether the call's client follows redirects: it sent the request
    /// header `grpc-compio-redirect: 1`. A server answers a call whose key
    /// another server owns ([`Lookup::Remote`](super::Lookup::Remote)) with a
    /// redirect whatever this says, unless it forwards such calls
    /// (`Server::remote_calls`), which by default forwards the calls of
    /// clients that don't follow redirects.
    pub fn follows_redirects(&self) -> bool {
        let value = self.metadata.get(super::remote::OPT_IN);
        super::remote::opts_in(value.map(|value| value.as_encoded_bytes()))
    }

    /// Whether the client ended the request without sending a message,
    /// once the router asked for it ([`Route::ReadMessage`]).
    pub fn message_missing(&self) -> bool {
        self.message.is_some_and(|message| message.missing)
    }
}

/// Finds the key a call is for, from its [`RouteRequest`]: its service and
/// method path, its authority and its request metadata.
///
/// It runs for every call before any of the call's body is read, so at
/// first it sees only headers. When the key is only in the request
/// message, it answers [`Route::ReadMessage`]: the server reads the first
/// message and asks again, with [`RouteRequest::message`] set. The server
/// runs the router on the slot that accepted the call; a
/// [`SlotAwareChannel`](crate::client::SlotAwareChannel) runs the same
/// router on each outgoing call, to learn which slot owns its key. A
/// closure `Fn(&RouteRequest) -> Route` is a router:
///
/// ```
/// use grpc_compio::routing::{Route, RouteKey, RouteRequest, Router};
///
/// fn by_shard() -> impl Router {
///     |req: &RouteRequest| {
///         if req.service() == "acme.v1.Admin" {
///             // Admin calls are for no shard: they run where they arrive.
///             return Route::Here;
///         }
///         match req.metadata().get("shard-id").and_then(|v| v.to_str().ok()) {
///             Some(id) => match id.parse::<u64>() {
///                 Ok(id) => Route::Key(RouteKey::from(id)),
///                 Err(_) => Route::Reject(grpc_compio::Status::invalid_argument("bad shard-id")),
///             },
///             None => Route::Here,
///         }
///     }
/// }
/// ```
pub trait Router: Clone + 'static {
    /// The route of the call `req`.
    fn route(&self, req: &RouteRequest<'_>) -> Route;
}

impl<F> Router for F
where
    F: Fn(&RouteRequest<'_>) -> Route + Clone + 'static,
{
    fn route(&self, req: &RouteRequest<'_>) -> Route {
        self(req)
    }
}

#[cfg(test)]
mod tests;
