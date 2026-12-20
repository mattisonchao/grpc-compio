//! A small xDS management server, for tests and interop: it serves a
//! [`Store`] of resources over ADS (state of the world), answering each
//! change of subscription and pushing every change of the store to every
//! stream. Resources come from a [`Scenario`] (JSON), or are set directly.
//! An [`LrsServer`] beside it takes the load reports of clusters that send
//! them here.
//!
//! Not a production control plane: no delta xDS, no per-node views, no
//! persistence. Enabled by the `control-plane` feature.

mod ads;
mod lrs;
mod scenario;
mod store;
#[cfg(test)]
mod tests;

pub use self::ads::{AdsResponses, AdsServer, NoDelta};
use self::store::Outbox;
pub use self::store::Store;
pub(crate) use self::store::serve_stream;
pub use lrs::{ClusterLoad, LrsServer};
pub use scenario::{Scenario, ScenarioError};
