//! xDS resources, decoded from the wire and validated into our own types.
//!
//! Each type follows the gRPC client's rules for that resource (gRFCs A27,
//! A28, A29, A31, A36, A37, A39, A42, A44 and the ones they build on): a
//! resource that breaks a rule is rejected as a whole, with an error naming
//! the field, and the management server receives a NACK.

// Deprecated proto fields (such as the old header matchers) are still part
// of what the gRPC client accepts.
#![allow(deprecated)]

use std::any::Any;
use std::collections::BTreeSet;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use prost::Message;

use crate::pb;

pub mod cluster;
pub mod endpoint;
pub mod filter;
pub mod listener;
pub mod matcher;
pub mod route;

pub use cluster::Cluster;
pub use endpoint::ClusterLoadAssignment;
pub use listener::Listener;
pub use route::RouteConfiguration;

/// Why a resource was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ValidationError(String);

impl ValidationError {
    pub(crate) fn new(msg: impl Into<String>) -> Self {
        ValidationError(msg.into())
    }

    /// Prefixes the message with the field it came from.
    pub(crate) fn at(self, field: impl fmt::Display) -> Self {
        ValidationError(format!("{field}: {}", self.0))
    }

    /// The error message.
    pub fn message(&self) -> &str {
        &self.0
    }
}

pub(crate) type VResult<T> = Result<T, ValidationError>;

macro_rules! bail {
    ($($t:tt)*) => {
        return Err($crate::resource::ValidationError::new(format!($($t)*)))
    };
}
pub(crate) use bail;

/// What validation needs to know beyond the resource itself.
#[derive(Debug, Clone, Default)]
pub(crate) struct DecodeContext {
    /// The certificate provider instances the bootstrap defines.
    pub(crate) certificate_providers: BTreeSet<String>,
    /// Whether the server that sent the resource is trusted (the
    /// `trusted_xds_server` feature): only then do routes keep
    /// `auto_host_rewrite` (gRFC A81).
    pub(crate) trusted_xds_server: bool,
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
    pub fn all_resources_required_in_sotw(self) -> bool {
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

/// A validated resource of any type.
pub(crate) type AnyResource = Rc<dyn Any>;

/// A validated resource type a watcher can ask for.
pub trait XdsResource: fmt::Debug + 'static {
    /// Its type.
    const TYPE: ResourceType;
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

/// The message name of a type URL: what follows the last `/`.
pub(crate) fn type_name(type_url: &str) -> &str {
    type_url.rsplit('/').next().unwrap_or(type_url)
}

/// The type name of an extension's config, looking through a `TypedStruct`
/// wrapper, and the config bytes when it is not wrapped.
pub(crate) fn extension_type(any: &prost_types::Any) -> VResult<(String, Option<&[u8]>)> {
    let name = type_name(&any.type_url);
    if name == "xds.type.v3.TypedStruct" {
        let ts = pb::xds::r#type::v3::TypedStruct::decode(&*any.value)
            .map_err(|e| ValidationError::new(format!("cannot decode TypedStruct: {e}")))?;
        return Ok((type_name(&ts.type_url).to_owned(), None));
    }
    if name == "udpa.type.v1.TypedStruct" {
        let ts = pb::udpa::r#type::v1::TypedStruct::decode(&*any.value)
            .map_err(|e| ValidationError::new(format!("cannot decode TypedStruct: {e}")))?;
        return Ok((type_name(&ts.type_url).to_owned(), None));
    }
    Ok((name.to_owned(), Some(&any.value)))
}

pub(crate) fn decode_msg<M: Message + Default>(bytes: &[u8], what: &str) -> VResult<M> {
    M::decode(bytes).map_err(|e| ValidationError::new(format!("cannot decode {what}: {e}")))
}

/// A protobuf `Duration` as a std one. Negative or malformed durations are
/// rejected.
pub(crate) fn duration(d: &prost_types::Duration) -> VResult<Duration> {
    if d.seconds < 0 || d.nanos < 0 {
        bail!("negative duration {}s {}ns", d.seconds, d.nanos);
    }
    if d.seconds > 315_576_000_000 || d.nanos > 999_999_999 {
        bail!("duration out of range: {}s {}ns", d.seconds, d.nanos);
    }
    Ok(Duration::new(d.seconds as u64, d.nanos as u32))
}

/// A `FractionalPercent` as parts per million, capped at one million.
pub(crate) fn per_million(f: &pb::envoy::r#type::v3::FractionalPercent) -> VResult<u32> {
    use pb::envoy::r#type::v3::fractional_percent::DenominatorType;
    let scale = match DenominatorType::try_from(f.denominator) {
        Ok(DenominatorType::Hundred) => 10_000,
        Ok(DenominatorType::TenThousand) => 100,
        Ok(DenominatorType::Million) => 1,
        Err(_) => bail!("unknown denominator {}", f.denominator),
    };
    Ok(f.numerator.saturating_mul(scale).min(1_000_000))
}

/// Whether a `ConfigSource` points at the ADS stream or the server the
/// resource came from: the only sources gRPC follows.
pub(crate) fn check_config_source(
    cs: Option<&pb::envoy::config::core::v3::ConfigSource>,
) -> VResult<()> {
    use pb::envoy::config::core::v3::config_source::ConfigSourceSpecifier;
    match cs.and_then(|c| c.config_source_specifier.as_ref()) {
        Some(ConfigSourceSpecifier::Ads(_)) | Some(ConfigSourceSpecifier::Self_(_)) => Ok(()),
        Some(_) => bail!("ConfigSource is neither ads nor self"),
        None => bail!("ConfigSource is missing"),
    }
}

#[cfg(test)]
pub(crate) mod testutil {
    //! Builders shared by the resource tests.

    use prost::Message;

    pub(crate) fn any<M: Message>(type_name: &str, m: &M) -> prost_types::Any {
        prost_types::Any {
            type_url: format!("type.googleapis.com/{type_name}"),
            value: m.encode_to_vec(),
        }
    }

    pub(crate) fn dur(secs: i64, nanos: i32) -> prost_types::Duration {
        prost_types::Duration {
            seconds: secs,
            nanos,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_urls_round_trip() {
        for t in ResourceType::ALL {
            assert_eq!(ResourceType::from_type_url(t.type_url()), Some(t));
        }
        assert_eq!(ResourceType::from_type_url("type.googleapis.com/x"), None);
        assert!(ResourceType::Listener.all_resources_required_in_sotw());
        assert!(ResourceType::Cluster.all_resources_required_in_sotw());
        assert!(!ResourceType::RouteConfiguration.all_resources_required_in_sotw());
        assert!(!ResourceType::ClusterLoadAssignment.all_resources_required_in_sotw());
        assert_eq!(ResourceType::Cluster.to_string(), "CDS");
    }

    #[test]
    fn durations() {
        use testutil::dur;
        assert_eq!(duration(&dur(1, 5)).unwrap(), Duration::new(1, 5));
        assert!(duration(&dur(-1, 0)).is_err());
        assert!(duration(&dur(0, -1)).is_err());
        assert!(duration(&dur(0, 1_000_000_000)).is_err());
        assert!(duration(&dur(315_576_000_001, 0)).is_err());
    }

    #[test]
    fn fractional_percents() {
        use pb::envoy::r#type::v3::FractionalPercent;
        let f = |numerator, denominator| {
            per_million(&FractionalPercent {
                numerator,
                denominator,
            })
        };
        assert_eq!(f(5, 0).unwrap(), 50_000);
        assert_eq!(f(5, 1).unwrap(), 500);
        assert_eq!(f(5, 2).unwrap(), 5);
        assert_eq!(f(500, 0).unwrap(), 1_000_000);
        assert_eq!(f(u32::MAX, 0).unwrap(), 1_000_000);
        assert!(f(1, 9).is_err());
    }

    #[test]
    fn wrapped_resources_are_unwrapped() {
        let listener = pb::envoy::config::listener::v3::Listener {
            name: "l".into(),
            ..Default::default()
        };
        let inner = testutil::any("envoy.config.listener.v3.Listener", &listener);
        let wrapper = pb::envoy::service::discovery::v3::Resource {
            resource: Some(inner),
            name: "l".into(),
            ..Default::default()
        };
        let any = testutil::any("envoy.service.discovery.v3.Resource", &wrapper);
        let (name, res) = ResourceType::Listener
            .decode(&any, &DecodeContext::default())
            .unwrap();
        assert_eq!(name, "l");
        // No api_listener, so the named resource is rejected.
        assert!(res.is_err());

        let err = ResourceType::Cluster
            .decode(&any, &DecodeContext::default())
            .unwrap_err();
        assert!(err.message().contains("in a response for"), "{err}");
    }
}
