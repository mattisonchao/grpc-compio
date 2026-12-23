//! Slot routing: running each call on the slot that owns its key.
//!
//! A *slot* is one compio runtime (one OS thread, many tasks) of `N`,
//! numbered `0..N` ([`SlotId`]). Its state is only touched on its thread;
//! other slots reach it through its inbox. `Slots` in the `server` module
//! starts one OS thread per slot; under compio-sim a slot is a simulated
//! core.
//!
//! A thread-per-core application keeps each piece of state (for example a
//! shard) on one slot. A server on several slots can run each call on the
//! slot that owns the call's key, whichever slot accepted it. The
//! application says *where*; grpc-compio does *how*:
//!
//! - a [`Router`] finds the key a call is for, from its path and request
//!   metadata ([`Route::Key`]), or keeps it where it arrived
//!   ([`Route::Here`]), or refuses it ([`Route::Reject`]);
//! - a [`Placement`] says which slot owns a key ([`Lookup`]): from this
//!   slot's own copy, and, when that misses, by awaiting
//!   [`resolve`](Placement::resolve).
//!
//! With `Server::route_by(placement, router)` on each slot's server, a call
//! whose key another slot owns is handed, unread, to that slot, and the
//! response names the owner in a `compio-owner-slot` header, so a
//! [`SlotAwareChannel`](crate::client::SlotAwareChannel) running the same
//! router learns it. Without `route_by`, every call runs on the slot that
//! accepted it.

#[cfg(feature = "server")]
mod counters;
#[cfg(feature = "server")]
mod lane;
mod placement;
mod range;
pub(crate) mod remote;
mod route;
#[cfg(feature = "server")]
mod slot;
mod slots;
#[cfg(feature = "server")]
pub(crate) mod steer;

#[cfg(feature = "server")]
pub(crate) use self::counters::{Gauge, Open};
#[cfg(feature = "server")]
pub(crate) use self::lane::Lane;
pub use self::placement::{Lookup, Placement};
pub use self::range::KeyRange;
pub use self::remote::RemoteTarget;
#[cfg(feature = "server")]
pub(crate) use self::remote::follows_redirects;
#[cfg(feature = "server")]
pub(crate) use self::route::FirstMessage;
pub(crate) use self::route::OWNER_SLOT;
pub use self::route::{Route, RouteKey, RouteRequest, Router};
#[cfg(feature = "server")]
pub(crate) use self::slot::Slot;
pub use self::slots::SlotId;
