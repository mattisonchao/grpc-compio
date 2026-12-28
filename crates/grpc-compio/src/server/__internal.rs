//! **Hidden and unstable.** Server hooks for grpc-compio's own crates
//! (xDS builds its per-connection filter chains on them: a
//! [`ConnectionGate`] admits each connection, with a [`CallFilter`]; the
//! health service's `Watch` streams end on shutdown with
//! [`EndOnShutdown`]). They may change in any release; nothing here is
//! covered by semver. Applications use an
//! [`Interceptor`](crate::service::Interceptor) and
//! [`Authenticate`](super::Authenticate) instead.

pub use super::gate::{Admission, CallFilter, ConnectionGate, Drain};
pub use super::stop::EndOnShutdown;
