//! The `xds:` name resolver ([gRFC A27], [gRFC A28]).
//!
//! It watches the listener of a target (`xds:///service` or
//! `xds://authority/service`) through a [`ConfigWatcher`] and turns each
//! complete configuration into a channel update:
//!
//! - the endpoints of every cluster the routes use, under the hierarchical
//!   path `cluster:<name>`, `<cluster>[child<n>]` (their priority), with
//!   their [`Locality`] for `wrr_locality`;
//! - a service config: `xds_cluster_manager_experimental` with a
//!   `cds_experimental` child per cluster, each holding the cluster's
//!   priority tree (or its error);
//! - the [`RouteTable`] as the config selector, which routes each call.
//!
//! LOGICAL_DNS clusters are resolved with the runtime's DNS on each update.
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A28]: https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md
//!
//! [`ConfigWatcher`]: crate::config::ConfigWatcher
//! [`Locality`]: grpc_compio::client::__internal::Locality
//! [`RouteTable`]: crate::routing::RouteTable

use std::collections::BTreeMap;
use std::net::SocketAddr;

use grpc_compio::transport::TransportSecurity;

mod rls;
mod selector;

pub use self::error::TargetError;
pub use self::xds_resolver::XdsResolver;
pub use selector::XdsConfigSelector;

/// Resolved LOGICAL_DNS clusters, by cluster.
type DnsAnswers = BTreeMap<String, Vec<SocketAddr>>;

/// The TLS of a tree's endpoints, by priority name and then by endpoint
/// hostname (which can set the SNI, gRFC A101).
type Tls = BTreeMap<String, BTreeMap<String, TransportSecurity>>;

/// A leaf cluster and the SNI its endpoints send.
type TlsKey = (String, Option<String>);

#[cfg(test)]
mod tests;

#[cfg(test)]
mod rls_policy_tests;

mod error;
#[cfg(test)]
mod tls_tests;
mod xds_resolver;
