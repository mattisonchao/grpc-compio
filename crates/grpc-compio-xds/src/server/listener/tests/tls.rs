//! TLS settings a server can and can't use, and certificate provider instances.

#[allow(clippy::wildcard_imports)]
use super::*;

/// Transport sockets and TLS contexts a server can't use are refused, each
/// with its reason (gRFC A29).
#[test]
fn unsupported_tls_settings() {
    use tls_pb::common_tls_context::ValidationContextType as V;
    let mut untyped = tls_socket(Some("id"), None, false);
    untyped.config_type = None;
    check_err(with_socket(untyped), "no typed_config");
    let mut upstream = tls_socket(Some("id"), None, false);
    upstream.config_type = Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
        "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext",
        &tls_pb::UpstreamTlsContext::default(),
    )));
    check_err(with_socket(upstream), "unsupported transport socket config");
    let mut garbage = tls_socket(Some("id"), None, false);
    if let Some(core_pb::transport_socket::ConfigType::TypedConfig(a)) = &mut garbage.config_type {
        a.value = vec![0xff, 0xff];
    }
    check_err(with_socket(garbage), "cannot decode DownstreamTlsContext");
    let cases: Vec<(core_pb::TransportSocket, &str)> = vec![
        (
            tls_edit(|c| c.common_tls_context = None),
            "no common_tls_context",
        ),
        (
            common_edit(|c| c.tls_certificates.push(Default::default())),
            "tls_certificates and SDS",
        ),
        (
            common_edit(|c| {
                c.tls_certificate_sds_secret_configs
                    .push(Default::default())
            }),
            "tls_certificates and SDS",
        ),
        (
            common_edit(|c| c.tls_params = Some(Default::default())),
            "tls_params",
        ),
        (
            common_edit(|c| c.custom_handshaker = Some(Default::default())),
            "custom_handshaker",
        ),
        (
            common_edit(|c| {
                c.validation_context_type =
                    Some(V::ValidationContextSdsSecretConfig(Default::default()))
            }),
            "unsupported validation_context_type",
        ),
        (
            validation_edit(|vc| vc.verify_certificate_spki.push("x".into())),
            "certificate pinning",
        ),
        (
            validation_edit(|vc| vc.verify_certificate_hash.push("x".into())),
            "certificate pinning",
        ),
        (
            validation_edit(|vc| vc.require_signed_certificate_timestamp = Some(true)),
            "require_signed_certificate_timestamp",
        ),
        (
            validation_edit(|vc| vc.crl = Some(Default::default())),
            "crl",
        ),
        (
            validation_edit(|vc| vc.custom_validator_config = Some(Default::default())),
            "custom_validator_config",
        ),
        (
            validation_edit(|vc| vc.match_typed_subject_alt_names.push(Default::default())),
            "SAN matchers",
        ),
        (
            validation_edit(|vc| vc.ca_certificate_provider_instance = None),
            "no ca_certificate_provider_instance",
        ),
    ];
    for (socket, want) in cases {
        check_err(with_socket(socket), want);
    }
}

/// The deprecated provider-instance fields still give the identity and the
/// client roots, and a combined validation context takes either.
#[test]
fn legacy_and_combined_provider_instances() {
    use tls_pb::common_tls_context::ValidationContextType as V;
    let tls_of = |socket| {
        check(with_socket(socket)).unwrap().filter_chains[0]
            .tls
            .clone()
            .unwrap()
    };
    // The legacy identity field.
    let tls = tls_of(common_edit(|c| {
        c.tls_certificate_provider_instance = None;
        c.tls_certificate_certificate_provider_instance = Some(legacy("id"));
    }));
    assert_eq!(tls.identity.instance_name, "id");
    assert_eq!(tls.identity.certificate_name, "legacy");
    // The legacy roots field, on its own.
    let tls = tls_of(common_edit(|c| {
        c.validation_context_type = Some(V::ValidationContextCertificateProviderInstance(legacy(
            "roots",
        )));
    }));
    let roots = tls.client_roots.unwrap();
    assert_eq!(roots.instance_name, "roots");
    assert_eq!(roots.certificate_name, "legacy");
    // Combined: the default context's instance wins over the legacy one.
    let combined = |default: Option<&str>, legacy_roots: Option<&str>| {
        common_edit(|c| {
            c.validation_context_type = Some(V::CombinedValidationContext(
                tls_pb::common_tls_context::CombinedCertificateValidationContext {
                    default_validation_context: Some(tls_pb::CertificateValidationContext {
                        ca_certificate_provider_instance: default.map(|n| {
                            tls_pb::CertificateProviderPluginInstance {
                                instance_name: n.into(),
                                certificate_name: "new".into(),
                            }
                        }),
                        ..Default::default()
                    }),
                    validation_context_certificate_provider_instance: legacy_roots.map(legacy),
                    ..Default::default()
                },
            ));
        })
    };
    let roots = tls_of(combined(Some("roots"), Some("id")))
        .client_roots
        .unwrap();
    assert_eq!(
        (
            roots.instance_name.as_str(),
            roots.certificate_name.as_str()
        ),
        ("roots", "new")
    );
    // A default context without an instance falls back to the legacy one.
    let roots = tls_of(combined(None, Some("roots"))).client_roots.unwrap();
    assert_eq!(
        (
            roots.instance_name.as_str(),
            roots.certificate_name.as_str()
        ),
        ("roots", "legacy")
    );
    // With neither, the default context is incomplete.
    check_err(
        with_socket(combined(None, None)),
        "no ca_certificate_provider_instance",
    );
    // A legacy instance missing from the bootstrap is refused too.
    check_err(
        with_socket(combined(None, Some("missing"))),
        "not in the bootstrap",
    );
}
