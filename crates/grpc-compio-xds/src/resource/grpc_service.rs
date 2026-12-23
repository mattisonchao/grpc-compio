//! The xDS `GrpcService` message ([gRFC A102]): how a filter or policy
//! reaches a side-channel service (ext_authz, ext_proc, rate limiting).
//! Crate-private until a consumer uses it.
//!
//! Only `google_grpc` is supported. From a server with the
//! `trusted_xds_server` feature, the target, credentials and initial
//! metadata come from the resource; from any other server, the target must
//! be in the bootstrap's `allowed_grpc_services`, which gives the
//! credentials, and the initial metadata is ignored. Validation follows
//! gRPC C++ (`xds_grpc_service_parser.cc`, `ParseXdsHeader`).
//!
//! [gRFC A102]: https://github.com/grpc/proposal/blob/master/A102-xds-grpc-service.md

use std::time::Duration;

use base64::Engine as _;
use grpc_compio::client::__internal::TargetUri;
use grpc_compio::client::resolver::ResolverRegistry;

use super::{DecodeContext, VResult, ValidationError, bail, decode_msg, duration, extension_type};
use crate::bootstrap::{CallCreds, ChannelCreds};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::extensions::grpc_service::call_credentials::access_token::v3 as access_token_pb;
use crate::pb::envoy::extensions::grpc_service::channel_credentials::tls::v3 as tls_creds_pb;
use crate::pb::envoy::extensions::grpc_service::channel_credentials::xds::v3 as xds_creds_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;
use crate::resource::cluster::CertificateProviderInstance;

const GOOGLE_DEFAULT: &str =
    "envoy.extensions.grpc_service.channel_credentials.google_default.v3.GoogleDefaultCredentials";
const INSECURE: &str =
    "envoy.extensions.grpc_service.channel_credentials.insecure.v3.InsecureCredentials";
const TLS: &str = "envoy.extensions.grpc_service.channel_credentials.tls.v3.TlsCredentials";
const XDS: &str = "envoy.extensions.grpc_service.channel_credentials.xds.v3.XdsCredentials";
const ACCESS_TOKEN: &str =
    "envoy.extensions.grpc_service.call_credentials.access_token.v3.AccessTokenCredentials";

/// The longest header name and value accepted, as gRPC C++ (`ParseXdsHeader`:
/// 16384 for names; gRFC A102 says 32768 for both).
const MAX_HEADER_NAME: usize = 16384;
const MAX_HEADER_VALUE: usize = 32768;

/// A validated `GrpcService`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GrpcService {
    /// The side channel's target, such as `dns:///ratelimit.example:443`.
    pub(crate) target_uri: String,
    /// How the side channel is secured.
    pub(crate) channel_creds: SideChannelCreds,
    /// Call credentials for its RPCs.
    pub(crate) call_creds: Vec<SideCallCreds>,
    /// The deadline of its RPCs; `None` for none.
    pub(crate) timeout: Option<Duration>,
    /// Metadata added to its RPCs (from trusted servers only); values of
    /// `-bin` keys decoded.
    pub(crate) initial_metadata: Vec<(String, Vec<u8>)>,
}

/// A side-channel service the bootstrap's `allowed_grpc_services` allows
/// (gRFC A102), with the credentials used for it whatever the resource says.
/// The bootstrap field isn't read yet: the first feature that uses side
/// channels reads it, behind its own guard, as gRPC C++ does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AllowedService {
    pub(crate) channel_creds: ChannelCreds,
    pub(crate) call_creds: Vec<CallCreds>,
}

/// A side channel's channel credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SideChannelCreds {
    /// From the bootstrap's `allowed_grpc_services`.
    Bootstrap(ChannelCreds),
    GoogleDefault,
    Insecure,
    Tls {
        roots: CertificateProviderInstance,
        identity: Option<CertificateProviderInstance>,
    },
    /// xDS credentials, with these when the side channel's cluster has no
    /// TLS.
    Xds {
        fallback: Box<SideChannelCreds>,
    },
}

/// A side channel's call credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SideCallCreds {
    /// From the bootstrap's `allowed_grpc_services`.
    Bootstrap(CallCreds),
    /// `authorization: Bearer <token>`.
    AccessToken(String),
}

/// Validates `g`, from a server described by `ctx`.
///
/// Nothing outside the tests calls this yet: its consumers will be the
/// filters that reach a side-channel service (ext_authz, ext_proc). Being the
/// root of this module, the `expect` keeps the whole parser alive until then.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no consumer before ext_authz and ext_proc")
)]
pub(crate) fn parse(g: &core_pb::GrpcService, ctx: &DecodeContext) -> VResult<GrpcService> {
    let timeout = match &g.timeout {
        None => None,
        Some(d) => {
            let d = duration(d).map_err(|e| e.at("timeout"))?;
            if d.is_zero() {
                return Err(ValidationError::new("duration must be positive").at("timeout"));
            }
            Some(d)
        }
    };
    let initial_metadata = if ctx.trusted_xds_server {
        g.initial_metadata
            .iter()
            .enumerate()
            .map(|(i, h)| header(h).map_err(|e| e.at(format!("initial_metadata[{i}]"))))
            .collect::<VResult<_>>()?
    } else {
        Vec::new()
    };
    let google = match &g.target_specifier {
        Some(core_pb::grpc_service::TargetSpecifier::GoogleGrpc(google)) => google,
        _ => return Err(ValidationError::new("field not set").at("google_grpc")),
    };
    let target_uri = google.target_uri.clone();
    if !valid_target(&target_uri) {
        return Err(ValidationError::new("invalid target URI").at("google_grpc.target_uri"));
    }
    let (channel_creds, call_creds) = if ctx.trusted_xds_server {
        let channel = channel_creds(&google.channel_credentials_plugin, ctx)
            .map_err(|e| e.at("google_grpc.channel_credentials_plugin"))?;
        let mut calls = Vec::new();
        for (i, any) in google.call_credentials_plugin.iter().enumerate() {
            let at = |e: ValidationError| e.at(format!("google_grpc.call_credentials_plugin[{i}]"));
            if let Some(c) = call_creds(any).map_err(at)? {
                calls.push(c);
            }
        }
        (channel, calls)
    } else {
        let Some(allowed) = ctx.allowed_grpc_services.get(&target_uri) else {
            return Err(ValidationError::new(
                "service not present in \"allowed_grpc_services\" in bootstrap config",
            )
            .at("google_grpc.target_uri"));
        };
        (
            SideChannelCreds::Bootstrap(allowed.channel_creds.clone()),
            allowed
                .call_creds
                .iter()
                .cloned()
                .map(SideCallCreds::Bootstrap)
                .collect(),
        )
    };
    Ok(GrpcService {
        target_uri,
        channel_creds,
        call_creds,
        timeout,
        initial_metadata,
    })
}

/// Whether gRPC can resolve `target`: a scheme with a resolver (here, or
/// `xds`), or an address for the default `dns` scheme.
fn valid_target(target: &str) -> bool {
    if target.is_empty() {
        return false;
    }
    if TargetUri::parse(target).is_some_and(|t| t.scheme() == "xds") {
        return true;
    }
    ResolverRegistry::new().build(target).is_ok()
}

/// The first supported entry of a `channel_credentials_plugin` list, which
/// must have one.
fn channel_creds(list: &[prost_types::Any], ctx: &DecodeContext) -> VResult<SideChannelCreds> {
    if list.is_empty() {
        bail!("field not set");
    }
    for (i, any) in list.iter().enumerate() {
        if let Some(c) = one_channel_creds(any, ctx).map_err(|e| e.at(format!("[{i}]")))? {
            return Ok(c);
        }
    }
    bail!("no supported channel credentials type found")
}

/// A `channel_credentials_plugin` entry; `None` for an unsupported type.
fn one_channel_creds(
    any: &prost_types::Any,
    ctx: &DecodeContext,
) -> VResult<Option<SideChannelCreds>> {
    let (name, bytes) = extension_type(any)?;
    let supported = [GOOGLE_DEFAULT, INSECURE, TLS, XDS].contains(&name.as_str());
    if !supported {
        return Ok(None);
    }
    let Some(bytes) = bytes else {
        bail!("can't decode config");
    };
    Ok(Some(match name.as_str() {
        GOOGLE_DEFAULT => SideChannelCreds::GoogleDefault,
        INSECURE => SideChannelCreds::Insecure,
        TLS => {
            let tls: tls_creds_pb::TlsCredentials = decode_msg(bytes, "TlsCredentials")?;
            let roots = provider_instance(tls.root_certificate_provider.as_ref(), ctx)
                .map_err(|e| e.at("root_certificate_provider"))?
                .ok_or_else(|| {
                    ValidationError::new("field not set").at("root_certificate_provider")
                })?;
            let identity = provider_instance(tls.identity_certificate_provider.as_ref(), ctx)
                .map_err(|e| e.at("identity_certificate_provider"))?;
            SideChannelCreds::Tls { roots, identity }
        }
        _ => {
            let xds: xds_creds_pb::XdsCredentials = decode_msg(bytes, "XdsCredentials")?;
            let fallback = xds
                .fallback_credentials
                .as_ref()
                .ok_or_else(|| ValidationError::new("field not set").at("fallback_credentials"))?;
            let fallback = one_channel_creds(fallback, ctx)
                .map_err(|e| e.at("fallback_credentials"))?
                .ok_or_else(|| {
                    ValidationError::new("unsupported channel credentials type")
                        .at("fallback_credentials")
                })?;
            SideChannelCreds::Xds {
                fallback: Box::new(fallback),
            }
        }
    }))
}

/// A certificate provider instance, which must be in the bootstrap (as in
/// `CommonTlsContext`, gRFC A29).
fn provider_instance(
    i: Option<&tls_pb::common_tls_context::CertificateProviderInstance>,
    ctx: &DecodeContext,
) -> VResult<Option<CertificateProviderInstance>> {
    let Some(i) = i else {
        return Ok(None);
    };
    if !ctx.certificate_providers.contains(&i.instance_name) {
        bail!(
            "certificate provider instance {:?} is not in the bootstrap",
            i.instance_name
        );
    }
    Ok(Some(CertificateProviderInstance {
        instance_name: i.instance_name.clone(),
        certificate_name: i.certificate_name.clone(),
    }))
}

/// A `call_credentials_plugin` entry; `None` for an unsupported type.
fn call_creds(any: &prost_types::Any) -> VResult<Option<SideCallCreds>> {
    let (name, bytes) = extension_type(any)?;
    if name != ACCESS_TOKEN {
        return Ok(None);
    }
    let Some(bytes) = bytes else {
        bail!("can't decode config");
    };
    let token: access_token_pb::AccessTokenCredentials =
        decode_msg(bytes, "AccessTokenCredentials")?;
    if token.token.is_empty() {
        return Err(ValidationError::new("field not set").at("token"));
    }
    Ok(Some(SideCallCreds::AccessToken(token.token)))
}

/// A `HeaderValue` as metadata (gRFC A102): `raw_value`, else `value`; a
/// `-bin` key's value is base64 and comes out decoded.
pub(crate) fn header(h: &core_pb::HeaderValue) -> VResult<(String, Vec<u8>)> {
    let key = &h.key;
    if key.len() > MAX_HEADER_NAME {
        return Err(ValidationError::new(format!("longer than {MAX_HEADER_NAME} bytes")).at("key"));
    }
    if key.starts_with(':') || key.starts_with("grpc-") || key == "host" {
        return Err(ValidationError::new(format!("header {key:?} not allowed")).at("key"));
    }
    let legal = !key.is_empty()
        && key.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
        });
    if !legal {
        return Err(ValidationError::new(format!("illegal header key {key:?}")).at("key"));
    }
    let binary = key.ends_with("-bin");
    let value = match value_of(&h.raw_value, binary).map_err(|e| e.at("raw_value"))? {
        Some(v) => v,
        None => value_of(h.value.as_bytes(), binary)
            .map_err(|e| e.at("value"))?
            .ok_or_else(|| ValidationError::new("either value or raw_value must be set"))?,
    };
    Ok((key.clone(), value))
}

fn value_of(value: &[u8], binary: bool) -> VResult<Option<Vec<u8>>> {
    if value.is_empty() {
        return Ok(None);
    }
    if value.len() > MAX_HEADER_VALUE {
        bail!("longer than {MAX_HEADER_VALUE} bytes");
    }
    if binary {
        // Padded or not, as absl::Base64Unescape.
        let trimmed = value
            .strip_suffix(b"==")
            .or_else(|| value.strip_suffix(b"="))
            .unwrap_or(value);
        return base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(trimmed)
            .map(Some)
            .map_err(|_| ValidationError::new("invalid base64"));
    }
    if !value.iter().all(|b| (0x20..=0x7e).contains(b)) {
        bail!("illegal header value");
    }
    Ok(Some(value.to_vec()))
}

#[cfg(test)]
mod tests;
