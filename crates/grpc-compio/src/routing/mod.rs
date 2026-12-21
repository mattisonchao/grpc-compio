//! Core routing: running each call on the core that owns its key.
//!
//! A thread-per-core application keeps each piece of state (for example a
//! shard) on one core. A server that serves on several cores (see
//! `PerCore`) can run each call on the core that owns the call's key,
//! whichever core accepted it. The application says *where*; grpc-compio
//! does *how*:
//!
//! - a [`Router`] finds the key a call is for, from its path and request
//!   metadata ([`Route::Key`]), or keeps it where it arrived
//!   ([`Route::Here`]), or refuses it ([`Route::Reject`]);
//! - a [`Placement`] says which core owns a key ([`Lookup`]): from this
//!   core's own copy, and, when that misses, by awaiting
//!   [`resolve`](Placement::resolve).
//!
//! With `Server::route_by(placement, router)` on each core's server, a call
//! whose key another core owns is handed, unread, to that core, and the
//! response names the owner in a `compio-owner-core` header, so a
//! [`CoreAwareChannel`](crate::client::CoreAwareChannel) running the same
//! router learns it. Without `route_by`, every call runs on the core that
//! accepted it.

mod cores;
#[cfg(feature = "server")]
mod counters;
#[cfg(feature = "server")]
mod group;
mod placement;
mod route;
#[cfg(feature = "server")]
pub(crate) mod steer;

#[cfg(feature = "server")]
pub use self::cores::Core;
pub use self::cores::CoreId;
#[cfg(feature = "server")]
pub(crate) use self::counters::{Gauge, Open};
#[cfg(feature = "server")]
pub(crate) use self::group::CoreClaim;
#[cfg(feature = "server")]
pub(crate) use self::group::CoreGroup;
pub use self::placement::{Lookup, Placement};
pub(crate) use self::route::OWNER_CORE;
pub use self::route::{Route, RouteKey, Router};
