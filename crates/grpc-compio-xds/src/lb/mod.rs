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

use std::rc::Rc;

use grpc_compio::client::lb::{ConfigErrors, Registry};
use serde_json::{Map, Value};

mod cds;
mod cluster_impl;
mod cluster_manager;
mod override_host;
mod rls;
#[cfg(test)]
pub(crate) mod testing;

pub use cluster_impl::{ClusterStats, LoadStore, LocalityStats};
pub use override_host::{EndpointHealth, status_json};
pub use rls::rls_policy;

/// The cluster manager child a call's route chose: `cluster:<name>` or
/// `cluster_specifier_plugin:<name>`. The xDS config selector puts it in
/// the call's request extensions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSelection(pub std::sync::Arc<str>);

/// The call's route asks for authority rewriting (`auto_host_rewrite`, gRFC
/// A81): `xds_cluster_impl_experimental` names each attempt's `:authority`
/// after the hostname of the endpoint it picks, when it has one. The xDS
/// config selector puts it in the call's request extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoHostRewrite;

/// grpc-compio's policies plus the xDS ones. Load reports of clusters that
/// report load go to `loads`.
pub fn registry(loads: Rc<LoadStore>) -> Registry {
    let mut r = Registry::default();
    r.register(cluster_manager::Builder);
    r.register(cds::Builder);
    r.register(cluster_impl::Builder { loads });
    r.register(override_host::Builder);
    r
}

/// Reads a `loadBalancingConfig` child list under `key` of `config`.
fn child_policy(
    config: &Map<String, Value>,
    key: &str,
    path: &str,
    registry: &Registry,
    errors: &mut ConfigErrors,
) -> Option<Rc<dyn grpc_compio::client::lb::LbConfig>> {
    let field = ConfigErrors::field(path, key);
    match config.get(key) {
        Some(list) => registry.parse_list(list, &field, errors),
        None => {
            errors.add(&field, "is required");
            None
        }
    }
}

fn string_field(
    config: &Map<String, Value>,
    key: &str,
    path: &str,
    errors: &mut ConfigErrors,
) -> Option<String> {
    let field = ConfigErrors::field(path, key);
    match config.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            errors.add(&field, "must be a string");
            None
        }
        None => {
            errors.add(&field, "is required");
            None
        }
    }
}
