//! **Hidden and unstable.** Server hooks for grpc-compio's own crates
//! (xDS builds its per-connection filter chains on them: a
//! [`ConnectionGate`] admits each connection, with a [`CallFilter`]). They may change
//! in any release; nothing here is covered by semver. Applications use
//! [`Layer`](crate::service::Layer)s, interceptors and
//! [`Authenticate`](super::Authenticate) instead.

pub use super::gate::{Admission, CallFilter, ConnectionGate, Drain};
