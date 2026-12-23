//! The xDS load-balancing policies, on grpc-compio's public policy API
//! (`grpc_compio::client::lb`):
//!
//! - `xds_cluster_manager_experimental`: one child per cluster (and per
//!   cluster specifier plugin); each call goes to the child its route chose
//!   ([`ClusterSelection`]).
//! - `cds_experimental`: one cluster; its child is the cluster's priority
//!   tree, or it fails with the cluster's error.
//! - `xds_cluster_impl_experimental`: drops, circuit breaking and load
//!   reporting for one cluster's priority, and authority rewriting (A81).
//! - `xds_override_host_experimental`: stateful session affinity (A55).
//!
//! [`registry`] adds them to grpc-compio's own policies (priority,
//! weighted_target, wrr_locality, ring_hash, round_robin, ...).

mod cds;
mod cluster_impl;
mod cluster_manager;
mod override_host;
mod registry;
mod rls;
mod selection;
#[cfg(test)]
pub(crate) mod testing;

pub use self::registry::registry;
use self::registry::{child_policy, string_field};
pub use self::selection::{AutoHostRewrite, ClusterSelection};
pub use cluster_impl::{ClusterStats, LoadStore, LocalityStats, MetricStats};
pub use override_host::{EndpointHealth, status_json};
pub(crate) use rls::rls_policy;
