//! The cluster's transport socket and its TLS (gRFC A29, A86).

#[allow(clippy::wildcard_imports)]
use super::*;

/// The cluster's transport socket: an `UpstreamTlsContext`, or one in an
/// `Http11ProxyUpstreamTransport` (gRFC A86), which also turns on HTTP
/// CONNECT. The wrapper's own transport socket may be unset (plaintext) or
/// an `UpstreamTlsContext`, nothing else.
pub(super) fn transport_socket(
    ts: &crate::pb::envoy::config::core::v3::TransportSocket,
    ctx: &DecodeContext,
) -> VResult<(Option<UpstreamTls>, bool)> {
    use crate::pb::envoy::config::core::v3::transport_socket::ConfigType;
    if let Some(ConfigType::TypedConfig(any)) = &ts.config_type
        && type_name(&any.type_url) == HTTP_11_PROXY_TYPE
        // Behind GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT, as in C++; without it
        // the wrapper is an unsupported transport socket.
        && ctx.experiments.http_connect
    {
        let wrapper: http_11_pb::Http11ProxyUpstreamTransport =
            decode_msg(&any.value, "Http11ProxyUpstreamTransport")?;
        let tls = match &wrapper.transport_socket {
            Some(inner) => {
                validate_transport_socket(inner, ctx).map_err(|e| e.at("transport_socket"))?
            }
            None => None,
        };
        return Ok((tls, true));
    }
    Ok((validate_transport_socket(ts, ctx)?, false))
}

pub(super) fn validate_transport_socket(
    ts: &crate::pb::envoy::config::core::v3::TransportSocket,
    ctx: &DecodeContext,
) -> VResult<Option<UpstreamTls>> {
    use crate::pb::envoy::config::core::v3::transport_socket::ConfigType;
    let any = match &ts.config_type {
        Some(ConfigType::TypedConfig(any)) => any,
        None => bail!("no typed_config"),
    };
    let (tn, bytes) = extension_type(any)?;
    let Some(bytes) = bytes.filter(|_| tn == UPSTREAM_TLS_TYPE) else {
        bail!("unsupported transport socket {tn:?}");
    };
    let tls = tls_pb::UpstreamTlsContext::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode UpstreamTlsContext: {e}")))?;
    let common = tls
        .common_tls_context
        .as_ref()
        .ok_or_else(|| ValidationError::new("UpstreamTlsContext has no common_tls_context"))?;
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

    let check_instance = |name: &str, cert: &str| -> VResult<CertificateProviderInstance> {
        if !ctx.certificate_providers.contains(name) {
            bail!("certificate provider instance {name:?} is not in the bootstrap");
        }
        Ok(CertificateProviderInstance {
            instance_name: name.to_owned(),
            certificate_name: cert.to_owned(),
        })
    };

    let identity = if let Some(i) = &common.tls_certificate_provider_instance {
        Some(check_instance(&i.instance_name, &i.certificate_name)?)
    } else if let Some(i) = &common.tls_certificate_certificate_provider_instance {
        Some(check_instance(&i.instance_name, &i.certificate_name)?)
    } else {
        None
    };

    use tls_pb::common_tls_context::ValidationContextType;
    let (vc, legacy_instance) = match &common.validation_context_type {
        Some(ValidationContextType::ValidationContext(vc)) => (Some(vc), None),
        Some(ValidationContextType::CombinedValidationContext(c)) => (
            c.default_validation_context.as_ref(),
            c.validation_context_certificate_provider_instance.as_ref(),
        ),
        Some(ValidationContextType::ValidationContextCertificateProviderInstance(i)) => {
            (None, Some(i))
        }
        Some(_) => bail!("unsupported validation_context_type"),
        None => bail!("no validation context: the roots are required"),
    };
    let mut roots = None;
    let mut san_matchers = Vec::new();
    if let Some(vc) = vc {
        if !vc.verify_certificate_spki.is_empty() || !vc.verify_certificate_hash.is_empty() {
            bail!("certificate pinning is not supported");
        }
        if vc.require_signed_certificate_timestamp == Some(true) {
            bail!("require_signed_certificate_timestamp is not supported");
        }
        if vc.crl.is_some() {
            bail!("crl is not supported");
        }
        if let Some(i) = &vc.ca_certificate_provider_instance {
            roots = Some(RootCerts::Provider(check_instance(
                &i.instance_name,
                &i.certificate_name,
            )?));
        } else if vc.system_root_certs.is_some() {
            roots = Some(RootCerts::System);
        }
        for (i, m) in vc.match_subject_alt_names.iter().enumerate() {
            san_matchers.push(
                StringMatcher::from_pb(m)
                    .map_err(|e| e.at(format!("match_subject_alt_names[{i}]")))?,
            );
        }
    }
    if roots.is_none()
        && let Some(i) = legacy_instance
    {
        roots = Some(RootCerts::Provider(check_instance(
            &i.instance_name,
            &i.certificate_name,
        )?));
    }
    let roots = roots.ok_or_else(|| ValidationError::new("no root certificate provider"))?;
    // gRFC A101, unless GRPC_EXPERIMENTAL_XDS_SNI is false (as in C++).
    let (sni, auto_host_sni, auto_sni_san_validation) = if !ctx.experiments.xds_sni {
        (String::new(), false, false)
    } else {
        if tls.sni.len() > 255 {
            bail!("sni must be at most 255 characters");
        }
        (tls.sni, tls.auto_host_sni, tls.auto_sni_san_validation)
    };
    Ok(Some(UpstreamTls {
        roots,
        identity,
        san_matchers,
        sni,
        auto_host_sni,
        auto_sni_san_validation,
    }))
}
