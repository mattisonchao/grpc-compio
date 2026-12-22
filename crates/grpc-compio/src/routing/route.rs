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
}

/// What a [`Router`] sees of a call: its headers, before any of its body.
///
/// Its fields are private, so later versions can tell routers more without
/// breaking them.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct RouteRequest<'a> {
    authority: Option<&'a str>,
    path: &'a str,
    metadata: &'a MetadataMap,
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
        }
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
}

/// Finds the key a call is for, from its [`RouteRequest`]: its service and
/// method path, its authority and its request metadata.
///
/// It runs for every call before any of the call's body is read, so it
/// sees only headers: a key carried only in the request message can't be
/// routed on. Clients send the key as metadata too. The server runs the
/// router on the slot that accepted the call; a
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
