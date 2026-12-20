//! Core routing: sending each call to the core that owns its key.
//!
//! A thread-per-core application keeps each piece of state (for example a
//! shard) on one core. Each call carries a *route key*, a `u64` such as a
//! shard id, and a [`Placement`] maps the key to the [`CoreId`] that owns it.
//! The application uses the same placement to decide where it keeps its
//! state, and clients can compute it too, to connect straight to the owner.
//!
//! - [`HashPlacement`] (the usual choice) computes the core from the key and
//!   the number of cores alone. It is a fixed, documented function, so a
//!   client in any language can compute the same answer.
//! - [`BucketPlacement`] hashes keys into a fixed number of buckets and maps
//!   each bucket to a core through a table the application can change at
//!   runtime, to move load off a busy core.
//! - Any other rule: implement [`Placement`] over the application's own
//!   table.
//!
//! [`CoreGroup`] gives each core an inbox, so one core can hand work to
//! another, for example a call that arrived on a core that doesn't own its key.

mod bucket;
mod group;
mod placement;
mod route;
#[cfg(feature = "server")]
pub(crate) mod service;
mod steer;

pub use bucket::{BucketPlacement, BucketTable};
pub use group::{CoreGroup, CoreHandle, Inbox, Job, SendError};
pub use placement::{CoreId, HashPlacement, Placement, PlacementSpec, jump_hash, mix64};
pub use route::{Route, RouteKey, Router};
