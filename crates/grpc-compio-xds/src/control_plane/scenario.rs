//! Scenarios: what a control plane serves, in a short JSON form.
//!
//! ```json
//! {
//!   "listeners": [{"name": "svc", "route_config": "rc",
//!                  "fault": {"abort": {"grpc_status": 14, "percent": 100}}}],
//!   "route_configs": [{"name": "rc", "virtual_hosts": [{"domains": ["*"], "routes": [
//!     {"prefix": "/", "headers": [{"name": "x-route", "exact": "a"}], "cluster": "a"},
//!     {"prefix": "/", "weighted_clusters": {"a": 1, "b": 3}}
//!   ]}]}],
//!   "clusters": [{"name": "a", "lb_policy": "round_robin"},
//!                {"name": "agg", "aggregate": ["a", "b"]},
//!                {"name": "dns", "dns": "localhost:8080"}],
//!   "endpoints": [{"name": "a", "addresses": ["127.0.0.1:8081"]},
//!                 {"name": "b", "localities": [
//!                    {"zone": "z1", "weight": 2, "priority": 0, "addresses": ["127.0.0.1:8082"]}]}]
//! }
//! ```
//!
//! - A listener is a client API listener with its routes in RDS
//!   (`route_config`). `fault` adds an HTTPFault filter before the router:
//!   `abort` (`grpc_status` or `http_status`) and `delay` (`fixed_ms`),
//!   each with a `percent`. `session` (`{"name", "path", "ttl_sec"}`) adds
//!   a cookie-based stateful session filter (gRFC A55).
//! - A route matches `prefix` (default `/`) or `path`, and `headers`
//!   (`exact`, `prefix` or `present`), and goes to a `cluster` or
//!   `weighted_clusters`. It may carry its own `fault`, overriding the
//!   listener's, a `retry` (`{"on": "unavailable", "num_retries": 2}`), and
//!   `"auto_host_rewrite": true` (gRFC A81).
//! - A cluster is EDS (`eds_service_name` optional), `dns` (LOGICAL_DNS
//!   `host:port`) or `aggregate`. `lb_policy` is `round_robin` (default),
//!   `ring_hash` or `least_request`; `max_requests` sets circuit breaking,
//!   `lrs: true` reports load to this server.
//! - Endpoints are named by cluster (or EDS service name): `addresses` in
//!   one locality (each `"ip:port"`; a list of one endpoint's addresses, the
//!   first then its `additional_addresses`; or `{"address", "hostname"}` to
//!   give the endpoint a hostname), or `localities` with weights and
//!   priorities; `drops` lists `{"category", "per_million"}`.
//! - A server listener (gRFC A36) is for `address` (named by the listener
//!   template `grpc/server?xds.resource.listening_address=<address>`
//!   unless it has a `name`), with one default filter chain: routes in RDS
//!   (`route_config`) or inline (`routes`), an optional `rbac`
//!   (`{"action": "ALLOW"|"DENY", "paths": [...]}`) before the router,
//!   and optional `tls` (`{"identity", "roots", "require_client_certificate"}`,
//!   certificate provider instance names). A server's routes say
//!   `"non_forwarding": true`.
//! - A cluster's `tls` (`{"roots", "identity", "san": [exact...]}`) is its
//!   UpstreamTlsContext, for clients in xDS secure mode (gRFC A29).

use prost::Message;
use serde_json::Value;

use super::Store;
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::config::rbac::v3 as rbac_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::extensions::filters::common::fault::v3 as common_fault_pb;
use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;
use crate::pb::envoy::extensions::filters::http::rbac::v3 as rbac_filter_pb;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use crate::pb::envoy::r#type::v3 as type_pb;
use crate::resource::ResourceType;

/// A scenario that could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid scenario: {0}")]
#[must_use]
pub struct ScenarioError(String);

fn err(msg: impl Into<String>) -> ScenarioError {
    ScenarioError(msg.into())
}

/// The resources of a scenario, ready to serve.
#[derive(Debug, Clone, Default)]
pub struct Scenario {
    resources: Vec<(ResourceType, String, prost_types::Any)>,
    lrs_clusters: Vec<String>,
}

fn any<M: Message>(type_name: &str, m: &M) -> prost_types::Any {
    prost_types::Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: m.encode_to_vec(),
    }
}

fn str_of<'a>(v: &'a Value, key: &str, what: &str) -> Result<&'a str, ScenarioError> {
    v.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| err(format!("{what} needs a {key:?} string")))
}

fn list<'a>(v: &'a Value, key: &str) -> Result<&'a [Value], ScenarioError> {
    match v.get(key) {
        None => Ok(&[]),
        Some(Value::Array(a)) => Ok(a),
        Some(_) => Err(err(format!("{key:?} must be an array"))),
    }
}

fn percent(v: &Value) -> Option<type_pb::FractionalPercent> {
    let p = v.get("percent").and_then(Value::as_u64).unwrap_or(100);
    Some(type_pb::FractionalPercent {
        numerator: p.min(100) as u32,
        denominator: type_pb::fractional_percent::DenominatorType::Hundred as i32,
    })
}

mod cluster;
mod listener;
mod server;

use cluster::*;
use listener::*;
use server::*;

impl Scenario {
    /// Reads a scenario.
    pub fn from_json(text: &str) -> Result<Self, ScenarioError> {
        let v: Value = serde_json::from_str(text).map_err(|e| err(e.to_string()))?;
        let mut resources = Vec::new();
        let mut add = |ty, (name, any): (String, prost_types::Any)| resources.push((ty, name, any));
        for l in list(&v, "listeners")? {
            add(ResourceType::Listener, listener(l)?);
        }
        for l in list(&v, "server_listeners")? {
            add(ResourceType::Listener, server_listener(l)?);
        }
        for r in list(&v, "route_configs")? {
            add(ResourceType::RouteConfiguration, route_config(r)?);
        }
        let mut lrs_clusters = Vec::new();
        for c in list(&v, "clusters")? {
            let (name, any) = cluster(c)?;
            if c.get("lrs").and_then(Value::as_bool) == Some(true) {
                lrs_clusters.push(name.clone());
            }
            add(ResourceType::Cluster, (name, any));
        }
        for e in list(&v, "endpoints")? {
            add(ResourceType::ClusterLoadAssignment, endpoints(e)?);
        }
        Ok(Scenario {
            resources,
            lrs_clusters,
        })
    }

    /// The clusters that report load to this control plane (`"lrs": true`),
    /// for an [`LrsServer`](super::LrsServer).
    pub fn lrs_clusters(&self) -> &[String] {
        &self.lrs_clusters
    }

    pub(super) fn apply(&self, store: &Store) {
        for (ty, name, any) in &self.resources {
            store.set(*ty, name, any.clone());
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod server_tests;

#[cfg(test)]
mod rls_tests;
