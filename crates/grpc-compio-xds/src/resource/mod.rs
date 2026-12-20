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
use std::fmt;
use std::rc::Rc;

pub mod cluster;
pub(crate) mod composite;
mod decode;
pub mod endpoint;
mod error;
pub(crate) mod experiments;
pub mod filter;
pub(crate) mod grpc_service;
pub mod listener;
mod macros;
pub mod matcher;
pub mod metadata;
mod resource_type;
pub mod route;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod testutil;
mod unified_matcher;

pub use cluster::Cluster;
pub use endpoint::ClusterLoadAssignment;
pub use listener::Listener;
pub use metadata::{Metadata, MetadataValue};
pub use route::RouteConfiguration;

pub(crate) type VResult<T> = Result<T, ValidationError>;
pub(crate) use self::decode::{
    check_config_source, decode_msg, duration, extension_type, per_million, struct_json, type_name,
};
pub use self::error::ValidationError;
pub(crate) use self::macros::bail;
pub(crate) use self::resource_type::DecodeContext;
pub use self::resource_type::ResourceType;

/// A validated resource of any type.
pub(crate) type AnyResource = Rc<dyn Any>;

/// A validated resource type a watcher can ask for.
pub trait XdsResource: fmt::Debug + 'static {
    /// Its type.
    const TYPE: ResourceType;
}
