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
}

/// Finds the key a call is for, from its method path
/// (`/package.Service/Method`) and its request metadata.
///
/// It runs for every call, before any of the call's body is read, so the
/// key must come from the headers. The server runs it on the slot that
/// accepted the call; a [`SlotAwareChannel`](crate::client::SlotAwareChannel)
/// runs the same router on each outgoing call, to learn which slot owns
/// its key. A closure `Fn(&str, &MetadataMap) -> Route` is a router:
///
/// ```
/// use grpc_compio::metadata::MetadataMap;
/// use grpc_compio::routing::{Route, RouteKey, Router};
///
/// fn by_shard() -> impl Router {
///     |_path: &str, metadata: &MetadataMap| {
///         match metadata.get("shard-id").and_then(|v| v.to_str().ok()) {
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
    /// The route of a call to `path` with `metadata`.
    fn route(&self, path: &str, metadata: &MetadataMap) -> Route;
}

impl<F> Router for F
where
    F: Fn(&str, &MetadataMap) -> Route + Clone + 'static,
{
    fn route(&self, path: &str, metadata: &MetadataMap) -> Route {
        self(path, metadata)
    }
}

#[cfg(test)]
mod tests;
