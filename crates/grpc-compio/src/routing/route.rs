//! Routing a call: which key it is for.

use std::fmt;

use crate::Status;
use crate::metadata::MetadataMap;

/// The response header in which a server that routes calls names the core
/// owning the call's key (decimal), and from which a core-aware channel
/// learns it.
pub(crate) const OWNER_CORE: &str = "compio-owner-core";

/// The key a call is for, such as a shard or a tenant: what a
/// [`Placement`](super::Placement) maps to the core that owns it.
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
    /// The call is for this key: it runs on the core the placement names.
    Key(RouteKey),
    /// The call is for no key: it runs on the core that accepted it, and
    /// the placement isn't asked.
    Here,
    /// The call is refused with this status, on the core that accepted it.
    /// Its handler doesn't run.
    Reject(Status),
}

/// Finds the key a call is for, from its method path
/// (`/package.Service/Method`) and its request metadata.
///
/// It runs for every call, before any of the call's body is read, so the
/// key must come from the headers. The server runs it on the core that
/// accepted the call; a [`CoreAwareChannel`](crate::client::CoreAwareChannel)
/// runs the same router on each outgoing call, to learn which core owns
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
mod tests {
    use super::*;

    #[test]
    fn from_bytes_is_xxh3_64_with_seed_0() {
        // XXH3-64 test vectors, computed with the xxhash-rust crate; the empty
        // input's value is the one the XXH3 reference publishes.
        assert_eq!(RouteKey::from_bytes(b"").get(), 0x2d06_8005_38d3_94c2);
        assert_eq!(
            RouteKey::from_bytes(b"tenant-a").get(),
            0x635c_5beb_e6e5_f781
        );
    }

    #[test]
    fn numbers_round_trip() {
        let key = RouteKey::from(42);
        assert_eq!(key.get(), 42);
        assert_eq!(u64::from(key), 42);
        assert_eq!(key.to_string(), "42");
    }

    #[test]
    fn closures_are_routers() {
        fn route(router: &impl Router, shard: Option<&str>) -> Route {
            let mut metadata = MetadataMap::new();
            if let Some(shard) = shard {
                metadata.insert("shard-id", shard.parse().unwrap());
            }
            router.route("/test.Svc/Get", &metadata)
        }
        let router = |_path: &str, metadata: &MetadataMap| match metadata.get("shard-id") {
            Some(id) => Route::Key(RouteKey::from_bytes(id.as_encoded_bytes())),
            None => Route::Here,
        };
        assert!(matches!(route(&router, None), Route::Here));
        let Route::Key(key) = route(&router, Some("7")) else {
            panic!("a shard-id gives a key");
        };
        assert_eq!(key, RouteKey::from_bytes(b"7"));
    }
}
