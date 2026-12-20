//! Server-side listeners ([gRFC A36]): an address, filter chains with their
//! matches, TLS ([gRFC A29]) and HTTP connection managers with the HTTP
//! filters servers run (RBAC, [gRFC A41]; the router).
//!
//! The LDS decoder hands a listener with an `address` and no `api_listener`
//! here; watch it as a [`ServerListener`].
//!
//! [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
//! [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md
//! [gRFC A41]: https://github.com/grpc/proposal/blob/master/A41-xds-rbac.md

use std::collections::HashSet;
use std::net::IpAddr;

use prost::Message;

use super::chain::{CidrRange, FilterChainMatch, SourceType, find_duplicate};
use super::rbac::{RBAC_TYPE, RbacConfig, validate_filter};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;
use crate::resource::cluster::CertificateProviderInstance;
use crate::resource::listener::RouteSource;
use crate::resource::{
    DecodeContext, VResult, ValidationError, XdsResource, bail, check_config_source,
    extension_type, route,
};

const HCM_TYPE: &str =
    "envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager";
const ROUTER_TYPE: &str = "envoy.extensions.filters.http.router.v3.Router";
const TLS_SOCKET: &str = "envoy.transport_sockets.tls";
const DOWNSTREAM_TLS_TYPE: &str = "envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext";

/// A validated server-side listener.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ServerListener {
    /// The resource name.
    pub name: String,
    /// The address it is for; the server serves only when it is its own.
    pub address: IpAddr,
    /// The port it is for; 0 matches any.
    pub port: u32,
    /// The filter chains, with their matches.
    pub filter_chains: Vec<FilterChain>,
    /// The chain of connections no other chain matches.
    pub default_filter_chain: Option<FilterChain>,
}

impl XdsResource for ServerListener {
    const TYPE: crate::resource::ResourceType = crate::resource::ResourceType::Listener;
}

/// One filter chain.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FilterChain {
    /// Its name.
    pub name: String,
    /// Which connections it takes.
    pub matcher: FilterChainMatch,
    /// Its TLS; `None` uses the server's fallback credentials.
    pub tls: Option<DownstreamTls>,
    /// Its HTTP connection manager.
    pub http: ServerHttpConnectionManager,
}

/// TLS for a filter chain's connections ([gRFC A29]).
///
/// [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DownstreamTls {
    /// The server's certificate.
    pub identity: CertificateProviderInstance,
    /// The CAs client certificates are verified against; `None` asks for
    /// no client certificate.
    pub client_roots: Option<CertificateProviderInstance>,
    /// Whether a client must present a valid certificate.
    pub require_client_certificate: bool,
}

/// The parts of an `HttpConnectionManager` a server uses.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ServerHttpConnectionManager {
    /// Where the routes come from.
    pub routes: RouteSource,
    /// The HTTP filters, in order; the router is last.
    pub http_filters: Vec<ServerHttpFilter>,
}

/// An HTTP filter a server runs.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ServerHttpFilter {
    /// The filter instance's name.
    pub name: String,
    /// What it is.
    pub config: ServerFilterConfig,
}

/// The HTTP filters servers know.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ServerFilterConfig {
    /// RBAC (gRFC A41).
    Rbac(RbacConfig),
    /// The terminal router.
    Router,
    /// The composite filter (gRFC A103).
    Composite(crate::resource::filter::CompositeConfig),
}

/// Validates a server-side listener.
pub(crate) fn validate(l: listener_pb::Listener, ctx: &DecodeContext) -> VResult<ServerListener> {
    if !l.listener_filters.is_empty() {
        bail!("listener_filters are not supported");
    }
    if l.use_original_dst == Some(true) {
        bail!("use_original_dst is not supported");
    }
    let (address, port) = socket_address(l.address.as_ref())?;
    let mut filter_chains = Vec::with_capacity(l.filter_chains.len());
    for (i, chain) in l.filter_chains.iter().enumerate() {
        filter_chains
            .push(validate_chain(chain, ctx).map_err(|e| e.at(format!("filter_chains[{i}]")))?);
    }
    let matches: Vec<FilterChainMatch> = filter_chains.iter().map(|c| c.matcher.clone()).collect();
    if let Some((a, b)) = find_duplicate(&matches) {
        bail!("filter_chains[{a}] and filter_chains[{b}] have overlapping matches");
    }
    let default_filter_chain = l
        .default_filter_chain
        .as_ref()
        .map(|chain| validate_chain(chain, ctx))
        .transpose()
        .map_err(|e| e.at("default_filter_chain"))?;
    Ok(ServerListener {
        name: l.name,
        address,
        port,
        filter_chains,
        default_filter_chain,
    })
}

fn socket_address(address: Option<&core_pb::Address>) -> VResult<(IpAddr, u32)> {
    use core_pb::address::Address as A;
    use core_pb::socket_address::PortSpecifier;
    let Some(A::SocketAddress(sa)) = address.and_then(|a| a.address.as_ref()) else {
        bail!("address: not a socket address");
    };
    if sa.protocol != core_pb::socket_address::Protocol::Tcp as i32 {
        bail!("address: not TCP");
    }
    let ip = sa
        .address
        .parse()
        .map_err(|_| ValidationError::new(format!("address: invalid IP {:?}", sa.address)))?;
    let port = match sa.port_specifier {
        Some(PortSpecifier::PortValue(p)) => p,
        _ => bail!("address: no port_value"),
    };
    Ok((ip, port))
}

fn cidr(c: &core_pb::CidrRange) -> VResult<CidrRange> {
    let ip: IpAddr = c
        .address_prefix
        .parse()
        .map_err(|_| ValidationError::new(format!("invalid address {:?}", c.address_prefix)))?;
    Ok(CidrRange::new(ip, c.prefix_len.unwrap_or(0)))
}

fn cidrs(list: &[core_pb::CidrRange]) -> VResult<Vec<CidrRange>> {
    list.iter().map(cidr).collect()
}

fn validate_match(m: Option<&listener_pb::FilterChainMatch>) -> VResult<FilterChainMatch> {
    use listener_pb::filter_chain_match::ConnectionSourceType as S;
    let Some(m) = m else {
        return Ok(FilterChainMatch::default());
    };
    let source_type = match S::try_from(m.source_type) {
        Ok(S::Any) => SourceType::Any,
        Ok(S::SameIpOrLoopback) => SourceType::SameIpOrLoopback,
        Ok(S::External) => SourceType::External,
        Err(_) => bail!("unknown source_type {}", m.source_type),
    };
    Ok(FilterChainMatch {
        destination_port: m.destination_port,
        prefix_ranges: cidrs(&m.prefix_ranges).map_err(|e| e.at("prefix_ranges"))?,
        server_names: m.server_names.clone(),
        transport_protocol: m.transport_protocol.clone(),
        application_protocols: m.application_protocols.clone(),
        direct_source_prefix_ranges: cidrs(&m.direct_source_prefix_ranges)
            .map_err(|e| e.at("direct_source_prefix_ranges"))?,
        source_type,
        source_prefix_ranges: cidrs(&m.source_prefix_ranges)
            .map_err(|e| e.at("source_prefix_ranges"))?,
        source_ports: m.source_ports.clone(),
    })
}

fn validate_chain(chain: &listener_pb::FilterChain, ctx: &DecodeContext) -> VResult<FilterChain> {
    let matcher = validate_match(chain.filter_chain_match.as_ref())
        .map_err(|e| e.at("filter_chain_match"))?;
    let tls = match &chain.transport_socket {
        None => None,
        Some(ts) => validate_transport_socket(ts, ctx).map_err(|e| e.at("transport_socket"))?,
    };
    // Exactly one network filter: the HTTP connection manager.
    let [filter] = chain.filters.as_slice() else {
        bail!("filters: exactly one HttpConnectionManager is supported");
    };
    use listener_pb::filter::ConfigType;
    let Some(ConfigType::TypedConfig(any)) = &filter.config_type else {
        bail!("filters[0]: no typed_config");
    };
    let (type_name, bytes) = extension_type(any).map_err(|e| e.at("filters[0]"))?;
    let bytes = match bytes {
        Some(b) if type_name == HCM_TYPE => b,
        _ => bail!("filters[0]: unsupported network filter {type_name:?}"),
    };
    let hcm = hcm_pb::HttpConnectionManager::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode HttpConnectionManager: {e}")))?;
    let http = validate_hcm(hcm, ctx).map_err(|e| e.at("HttpConnectionManager"))?;
    Ok(FilterChain {
        name: chain.name.clone(),
        matcher,
        tls,
        http,
    })
}

fn validate_hcm(
    hcm: hcm_pb::HttpConnectionManager,
    ctx: &DecodeContext,
) -> VResult<ServerHttpConnectionManager> {
    use hcm_pb::http_connection_manager::RouteSpecifier;
    if hcm.xff_num_trusted_hops != 0 {
        bail!("xff_num_trusted_hops must be 0");
    }
    if !hcm.original_ip_detection_extensions.is_empty() {
        bail!("original_ip_detection_extensions are not supported");
    }
    let routes = match hcm.route_specifier {
        Some(RouteSpecifier::Rds(rds)) => {
            check_config_source(rds.config_source.as_ref()).map_err(|e| e.at("rds"))?;
            RouteSource::Rds(rds.route_config_name)
        }
        Some(RouteSpecifier::RouteConfig(rc)) => {
            RouteSource::Inline(route::validate(rc, ctx).map_err(|e| e.at("route_config"))?)
        }
        Some(RouteSpecifier::ScopedRoutes(_)) => bail!("scoped_routes are not supported"),
        None => bail!("no route_specifier"),
    };
    Ok(ServerHttpConnectionManager {
        routes,
        http_filters: validate_filters(&hcm.http_filters, ctx)?,
    })
}

fn validate_filters(
    filters: &[hcm_pb::HttpFilter],
    ctx: &DecodeContext,
) -> VResult<Vec<ServerHttpFilter>> {
    use hcm_pb::http_filter::ConfigType;
    let mut names = HashSet::new();
    let mut out = Vec::new();
    for (i, f) in filters.iter().enumerate() {
        let at = |e: ValidationError| e.at(format!("http_filters[{i}] {:?}", f.name));
        if f.name.is_empty() {
            return Err(at(ValidationError::new("empty filter name")));
        }
        if !names.insert(f.name.as_str()) {
            return Err(at(ValidationError::new("duplicate filter name")));
        }
        let any = match &f.config_type {
            Some(ConfigType::TypedConfig(any)) => any,
            Some(ConfigType::ConfigDiscovery(_)) if f.is_optional => continue,
            Some(ConfigType::ConfigDiscovery(_)) => {
                return Err(at(ValidationError::new(
                    "config_discovery is not supported",
                )));
            }
            None => return Err(at(ValidationError::new("no typed_config"))),
        };
        let (type_name, bytes) = extension_type(any).map_err(at)?;
        let config = match (type_name.as_str(), bytes) {
            (ROUTER_TYPE, _) => ServerFilterConfig::Router,
            (RBAC_TYPE, Some(bytes)) => ServerFilterConfig::Rbac(
                validate_filter(bytes, &f.name, &ctx.experiments).map_err(at)?,
            ),
            (crate::resource::composite::EXTENSION_WITH_MATCHER_TYPE, bytes)
                if ctx.experiments.composite_filter =>
            {
                ServerFilterConfig::Composite(
                    crate::resource::composite::top_level(
                        bytes,
                        crate::resource::composite::Side::Server,
                        1,
                        &ctx.experiments,
                        &crate::resource::filter::nested,
                    )
                    .map_err(at)?,
                )
            }
            _ if f.is_optional => continue,
            (other, _) => {
                return Err(at(ValidationError::new(format!(
                    "unsupported filter type {other:?}"
                ))));
            }
        };
        let last = i + 1 == filters.len();
        if config == ServerFilterConfig::Router && !last {
            return Err(at(ValidationError::new("terminal filter is not last")));
        }
        out.push(ServerHttpFilter {
            name: f.name.clone(),
            config,
        });
    }
    match out.last() {
        Some(f) if f.config == ServerFilterConfig::Router => Ok(out),
        _ => bail!("http_filters: the last filter must be the router"),
    }
}

// The legacy provider-instance fields are deprecated, and still accepted.
#[allow(deprecated)]
fn validate_transport_socket(
    ts: &core_pb::TransportSocket,
    ctx: &DecodeContext,
) -> VResult<Option<DownstreamTls>> {
    use core_pb::transport_socket::ConfigType;
    if ts.name != TLS_SOCKET {
        bail!("unsupported transport socket {:?}", ts.name);
    }
    let any = match &ts.config_type {
        Some(ConfigType::TypedConfig(any)) => any,
        None => bail!("no typed_config"),
    };
    let (tn, bytes) = extension_type(any)?;
    let Some(bytes) = bytes.filter(|_| tn == DOWNSTREAM_TLS_TYPE) else {
        bail!("unsupported transport socket config {tn:?}");
    };
    let tls = tls_pb::DownstreamTlsContext::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode DownstreamTlsContext: {e}")))?;
    if tls.require_sni == Some(true) {
        bail!("require_sni is not supported");
    }
    if tls.ocsp_staple_policy
        != tls_pb::downstream_tls_context::OcspStaplePolicy::LenientStapling as i32
    {
        bail!("ocsp_staple_policy must be LENIENT_STAPLING");
    }
    let common = tls
        .common_tls_context
        .as_ref()
        .ok_or_else(|| ValidationError::new("no common_tls_context"))?;
    if !common.tls_certificates.is_empty() || !common.tls_certificate_sds_secret_configs.is_empty()
    {
        bail!("tls_certificates and SDS are not supported");
    }
    if common.tls_params.is_some() {
        bail!("tls_params is not supported");
    }
    if common.custom_handshaker.is_some() {
        bail!("custom_handshaker is not supported");
    }
    let instance = |name: &str, cert: &str| -> VResult<CertificateProviderInstance> {
        if !ctx.certificate_providers.contains(name) {
            bail!("certificate provider instance {name:?} is not in the bootstrap");
        }
        Ok(CertificateProviderInstance {
            instance_name: name.to_owned(),
            certificate_name: cert.to_owned(),
        })
    };
    let identity = match (
        &common.tls_certificate_provider_instance,
        &common.tls_certificate_certificate_provider_instance,
    ) {
        (Some(i), _) => instance(&i.instance_name, &i.certificate_name)?,
        (None, Some(i)) => instance(&i.instance_name, &i.certificate_name)?,
        (None, None) => bail!("no tls_certificate_provider_instance: the identity is required"),
    };

    use tls_pb::common_tls_context::ValidationContextType;
    let (cvc, legacy) = match &common.validation_context_type {
        None => (None, None),
        Some(ValidationContextType::ValidationContext(vc)) => (Some(vc), None),
        Some(ValidationContextType::CombinedValidationContext(c)) => (
            c.default_validation_context.as_ref(),
            c.validation_context_certificate_provider_instance.as_ref(),
        ),
        Some(ValidationContextType::ValidationContextCertificateProviderInstance(i)) => {
            (None, Some(i))
        }
        Some(_) => bail!("unsupported validation_context_type"),
    };
    let mut client_roots = None;
    if let Some(vc) = cvc {
        if !vc.verify_certificate_spki.is_empty() || !vc.verify_certificate_hash.is_empty() {
            bail!("certificate pinning is not supported");
        }
        if vc.require_signed_certificate_timestamp == Some(true) {
            bail!("require_signed_certificate_timestamp is not supported");
        }
        if vc.crl.is_some() {
            bail!("crl is not supported");
        }
        if vc.custom_validator_config.is_some() {
            bail!("custom_validator_config is not supported");
        }
        if !vc.match_subject_alt_names.is_empty() || !vc.match_typed_subject_alt_names.is_empty() {
            bail!("SAN matchers are not supported on servers");
        }
        match &vc.ca_certificate_provider_instance {
            Some(i) => client_roots = Some(instance(&i.instance_name, &i.certificate_name)?),
            None if legacy.is_none() => {
                bail!("the validation context has no ca_certificate_provider_instance")
            }
            None => {}
        }
    }
    if client_roots.is_none()
        && let Some(i) = legacy
    {
        client_roots = Some(instance(&i.instance_name, &i.certificate_name)?);
    }
    let require_client_certificate = tls.require_client_certificate == Some(true);
    if require_client_certificate && client_roots.is_none() {
        bail!("require_client_certificate needs a validation context");
    }
    Ok(Some(DownstreamTls {
        identity,
        client_roots,
        require_client_certificate,
    }))
}

#[cfg(test)]
#[allow(deprecated)]
pub(crate) mod tests;
