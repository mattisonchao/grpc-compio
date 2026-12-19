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
//! - Any other rule: implement [`Placement`] over the application's own
//!   table.

mod placement;

pub use placement::{CoreId, HashPlacement, Placement, jump_hash, mix64};
