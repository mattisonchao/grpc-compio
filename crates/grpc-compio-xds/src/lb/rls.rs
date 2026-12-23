//! The `rls_experimental` policy for xDS channels: RLS's targets are
//! clusters, subscribed while the RLS cache names them (gRFC A74), so the
//! resolver brings their trees and endpoints to the policy's children.

use std::any::Any;

use grpc_compio_rls::{RlsPolicy, TargetSubscriber};

use crate::config::DynamicClusters;

/// Subscribes each RLS target cluster.
struct Subscriber(DynamicClusters);

impl TargetSubscriber for Subscriber {
    fn subscribe(&self, target: &str) -> Box<dyn Any> {
        Box::new(self.0.subscribe(target))
    }
}

/// The `rls_experimental` policy of an xDS channel to `host` (the target's
/// service name, the `host` extra key), subscribing target clusters through
/// `dynamic` ([`XdsResolver::dynamic_clusters`]). Register it in the
/// channel's registry beside [`registry`](super::registry)'s policies.
///
/// [`XdsResolver::dynamic_clusters`]: crate::resolver::XdsResolver::dynamic_clusters
pub(crate) fn rls_policy(dynamic: DynamicClusters, host: &str) -> RlsPolicy {
    RlsPolicy::new(host).subscriber(Subscriber(dynamic))
}
