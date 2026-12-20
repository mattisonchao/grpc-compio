use std::collections::BTreeSet;
use std::fmt;
use std::rc::Rc;

use prost::Message;

use super::cluster::Cluster;
use super::endpoint::ClusterLoadAssignment;
use super::listener::Listener;
use super::route::RouteConfiguration;
use super::{
    AnyResource, VResult, ValidationError, XdsResource, bail, cluster, endpoint, listener, route,
};
use crate::pb;

/// What validation needs to know beyond the resource itself.
#[derive(Debug, Clone, Default)]
pub(crate) struct DecodeContext {
    /// The certificate provider instances the bootstrap defines.
    pub(crate) certificate_providers: BTreeSet<String>,
    /// Whether the server that sent the resource is trusted (the
    /// `trusted_xds_server` feature): only then do routes keep
    /// `auto_host_rewrite` (gRFC A81).
    pub(crate) trusted_xds_server: bool,
    /// The C++ experiment guards in force.
    pub(crate) experiments: super::experiments::Experiments,
    /// Whether `UpstreamTlsContext`'s SNI fields are ignored: when
    /// `GRPC_EXPERIMENTAL_XDS_SNI` is set to false (on by default, as in
    /// gRPC C++; gRFC A101).
    pub(crate) ignore_sni: bool,
    /// The bootstrap's `allowed_grpc_services`, for `GrpcService`s from
    /// untrusted servers (gRFC A102). Not read from the bootstrap yet, so
    /// empty: as in gRPC C++, the field is read only behind the guard of a
    /// feature that uses side channels, and none does yet.
    pub(crate) allowed_grpc_services: std::rc::Rc<
        std::collections::BTreeMap<String, crate::resource::grpc_service::AllowedService>,
    >,
}

/// The kinds of resource this client understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum ResourceType {
    /// LDS: [`Listener`].
    Listener,
    /// RDS: [`RouteConfiguration`].
    RouteConfiguration,
    /// CDS: [`Cluster`].
    Cluster,
    /// EDS: [`ClusterLoadAssignment`].
    ClusterLoadAssignment,
}

const RESOURCE_WRAPPER: &str = "type.googleapis.com/envoy.service.discovery.v3.Resource";

impl ResourceType {
    /// Every type, in the order the client subscribes to them.
    pub const ALL: [ResourceType; 4] = [
        ResourceType::Listener,
        ResourceType::RouteConfiguration,
        ResourceType::Cluster,
        ResourceType::ClusterLoadAssignment,
    ];

    /// The type URL on the wire.
    pub fn type_url(self) -> &'static str {
        match self {
            ResourceType::Listener => "type.googleapis.com/envoy.config.listener.v3.Listener",
            ResourceType::RouteConfiguration => {
                "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"
            }
            ResourceType::Cluster => "type.googleapis.com/envoy.config.cluster.v3.Cluster",
            ResourceType::ClusterLoadAssignment => {
                "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment"
            }
        }
    }

    /// The type for a type URL.
    pub fn from_type_url(url: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.type_url() == url)
    }

    /// A short name for logs: `LDS`, `RDS`, `CDS` or `EDS`.
    pub fn short_name(self) -> &'static str {
        match self {
            ResourceType::Listener => "LDS",
            ResourceType::RouteConfiguration => "RDS",
            ResourceType::Cluster => "CDS",
            ResourceType::ClusterLoadAssignment => "EDS",
        }
    }

    /// Whether a state-of-the-world response lists every subscribed
    /// resource, so a resource missing from it has been deleted (LDS and
    /// CDS).
    pub fn is_all_resources_required_in_sotw(self) -> bool {
        matches!(self, ResourceType::Listener | ResourceType::Cluster)
    }

    /// Decodes and validates one resource. The outer error means even the
    /// name could not be read; the inner one rejects a named resource.
    pub(crate) fn decode(
        self,
        any: &prost_types::Any,
        ctx: &DecodeContext,
    ) -> VResult<(String, VResult<AnyResource>)> {
        let mut value: &[u8] = &any.value;
        let unwrapped;
        let mut type_url = any.type_url.as_str();
        if type_url == RESOURCE_WRAPPER {
            let wrapper = pb::envoy::service::discovery::v3::Resource::decode(value)
                .map_err(|e| ValidationError::new(format!("cannot decode Resource: {e}")))?;
            unwrapped = wrapper
                .resource
                .ok_or_else(|| ValidationError::new("Resource has no resource"))?;
            value = &unwrapped.value;
            type_url = &unwrapped.type_url;
        }
        if type_url != self.type_url() {
            bail!(
                "resource type {type_url:?} in a response for {:?}",
                self.type_url()
            );
        }
        fn erase<T: 'static>(r: VResult<T>) -> VResult<AnyResource> {
            r.map(|t| Rc::new(t) as AnyResource)
        }
        Ok(match self {
            ResourceType::Listener => listener::decode_any(value, ctx)?,
            ResourceType::RouteConfiguration => {
                let (n, r) = route::decode(value, ctx)?;
                (n, erase(r))
            }
            ResourceType::Cluster => {
                let (n, r) = cluster::decode(value, ctx)?;
                (n, erase(r))
            }
            ResourceType::ClusterLoadAssignment => {
                let (n, r) = endpoint::decode(value, ctx)?;
                (n, erase(r))
            }
        })
    }
}

impl fmt::Display for ResourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.short_name())
    }
}

impl XdsResource for Listener {
    const TYPE: ResourceType = ResourceType::Listener;
}

impl XdsResource for RouteConfiguration {
    const TYPE: ResourceType = ResourceType::RouteConfiguration;
}

impl XdsResource for Cluster {
    const TYPE: ResourceType = ResourceType::Cluster;
}

impl XdsResource for ClusterLoadAssignment {
    const TYPE: ResourceType = ResourceType::ClusterLoadAssignment;
}
