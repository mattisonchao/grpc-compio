//! Metadata on clusters, localities and endpoints ([gRFC A83], [gRFC A86]):
//! `typed_filter_metadata` values of the registered types, parsed, and
//! `filter_metadata` values as JSON.
//!
//! [gRFC A83]: https://github.com/grpc/proposal/blob/master/A83-xds-gcp-authn-filter.md
//! [gRFC A86]: https://github.com/grpc/proposal/blob/master/A86-xds-http-connect.md

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};

use super::experiments::Experiments;
use super::{VResult, ValidationError, bail, decode_msg, struct_json, type_name};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::extensions::filters::http::gcp_authn::v3 as gcp_authn_pb;

/// The type of an address in `typed_filter_metadata` (gRFC A86).
const ADDRESS_TYPE: &str = "envoy.config.core.v3.Address";
/// The type of a GCP authentication audience (gRFC A83).
const AUDIENCE_TYPE: &str = "envoy.extensions.filters.http.gcp_authn.v3.Audience";

/// A metadata value, by key.
pub type Metadata = BTreeMap<String, MetadataValue>;

/// One metadata value.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetadataValue {
    /// A `filter_metadata` value: a `google.protobuf.Struct`, as JSON.
    Json(serde_json::Value),
    /// An `envoy.config.core.v3.Address` (gRFC A86): an IP and a port.
    Address(SocketAddr),
    /// The `url` of an `extensions.filters.http.gcp_authn.v3.Audience`
    /// (gRFC A83): the audience of the identity tokens the GCP
    /// authentication filter sends to the cluster. Never empty.
    Audience(String),
}

/// Parses `metadata` as A83 says: each `typed_filter_metadata` value of a
/// registered type, which must be valid; values of other types are
/// ignored. Then each `filter_metadata` value whose key isn't taken yet,
/// as JSON. `Address` is registered only with HTTP CONNECT on.
pub(crate) fn parse(
    metadata: Option<&core_pb::Metadata>,
    experiments: &Experiments,
) -> VResult<Metadata> {
    let mut parsed = Metadata::new();
    let Some(metadata) = metadata else {
        return Ok(parsed);
    };
    for (key, any) in &metadata.typed_filter_metadata {
        let at = |e: ValidationError| e.at(format!("typed_filter_metadata[{key:?}]"));
        let value = match type_name(&any.type_url) {
            // Registered only with GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT, as in C++.
            ADDRESS_TYPE if experiments.http_connect => {
                MetadataValue::Address(address(&any.value).map_err(at)?)
            }
            AUDIENCE_TYPE => MetadataValue::Audience(audience(&any.value).map_err(at)?),
            _ => continue,
        };
        parsed.insert(key.clone(), value);
    }
    for (key, value) in &metadata.filter_metadata {
        parsed
            .entry(key.clone())
            .or_insert_with(|| MetadataValue::Json(serde_json::Value::Object(struct_json(value))));
    }
    Ok(parsed)
}

/// An `Audience` with a `url` (gRFC A83).
fn audience(bytes: &[u8]) -> VResult<String> {
    let audience: gcp_authn_pb::Audience = decode_msg(bytes, "Audience")?;
    if audience.url.is_empty() {
        bail!("Audience: url is empty");
    }
    Ok(audience.url)
}

/// An `Address` with a socket address of an IP and a port (gRFC A86).
fn address(bytes: &[u8]) -> VResult<SocketAddr> {
    use core_pb::address::Address as Kind;
    use core_pb::socket_address::PortSpecifier;
    let address: core_pb::Address = decode_msg(bytes, "Address")?;
    let Some(Kind::SocketAddress(socket)) = &address.address else {
        bail!("Address: socket_address is not set");
    };
    let Ok(ip) = socket.address.parse::<IpAddr>() else {
        bail!("Address: {:?} is not an IP address", socket.address);
    };
    let Some(PortSpecifier::PortValue(port)) = socket.port_specifier else {
        bail!("Address: port_value is not set");
    };
    let Ok(port) = u16::try_from(port) else {
        bail!("Address: port {port} is out of range");
    };
    Ok(SocketAddr::new(ip, port))
}

#[cfg(test)]
mod tests;
