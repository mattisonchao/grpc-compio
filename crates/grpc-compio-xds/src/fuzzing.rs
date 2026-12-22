//! Entry points for the fuzz targets in `fuzz/`. Built only under
//! `--cfg fuzzing` (which `cargo fuzz` sets), so it is never part of the API.

use crate::resource::DecodeContext;
use crate::resource::ResourceType;

/// What decoding one resource gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decoded {
    /// Not even the name could be read.
    Unnamed,
    /// Named, and rejected by validation.
    Rejected,
    /// Named and valid.
    Accepted,
}

/// Decodes and validates one resource of type `ty` from its protobuf
/// `bytes`, as a response would carry it: inside an `Any`, or inside a
/// `Resource` wrapper when `wrapped`. `trusted` is the server's
/// `trusted_xds_server` feature; `certificate_providers` names the
/// bootstrap's certificate provider instances.
pub fn decode(
    ty: ResourceType,
    bytes: &[u8],
    wrapped: bool,
    trusted: bool,
    certificate_providers: &[&str],
) -> Decoded {
    let any = prost_types::Any {
        type_url: ty.type_url().to_owned(),
        value: bytes.to_vec(),
    };
    let any = if wrapped {
        use prost::Message;
        let wrapper = crate::pb::envoy::service::discovery::v3::Resource {
            resource: Some(any),
            ..Default::default()
        };
        prost_types::Any {
            type_url: "type.googleapis.com/envoy.service.discovery.v3.Resource".to_owned(),
            value: wrapper.encode_to_vec(),
        }
    } else {
        any
    };
    let ctx = DecodeContext {
        certificate_providers: certificate_providers
            .iter()
            .map(|name| (*name).to_owned())
            .collect(),
        trusted_xds_server: trusted,
        // Every guarded parse path, so the fuzzer reaches them all.
        experiments: crate::resource::experiments::Experiments::all(),
        allowed_grpc_services: Default::default(),
    };
    match ty.decode(&any, &ctx) {
        Err(_) => Decoded::Unnamed,
        Ok((_, Err(_))) => Decoded::Rejected,
        Ok((_, Ok(_))) => Decoded::Accepted,
    }
}
