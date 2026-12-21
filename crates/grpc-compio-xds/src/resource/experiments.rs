//! The environment-variable guards gRPC C++ still puts on some xDS
//! features, with C++'s defaults, read once when an [`XdsClient`] is
//! built, and parsed as C++'s `IsExperimentEnvVarEnabled` does. The one
//! place grpc-compio-xds reads such a variable.
//!
//! [`XdsClient`]: crate::client::XdsClient

/// The guards xDS parsing honors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Experiments {
    /// `GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING`: the RBAC filter's
    /// `audit_logging_options` (gRFC A59). C++'s
    /// `xds_http_rbac_filter.cc` ignores them without it.
    pub(crate) rbac_audit_logging: bool,
    /// `GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT`: HTTP CONNECT through a proxy
    /// (gRFC A86): the `Http11ProxyUpstreamTransport` transport socket,
    /// `Address` metadata and locality metadata, as C++ gates them in
    /// `xds_cluster_parser.cc`, `xds_endpoint_parser.cc` and
    /// `xds_metadata_parser.cc`.
    pub(crate) http_connect: bool,
    /// `GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER`: the composite filter
    /// (gRFC A103) and its per-route override, which C++'s
    /// `xds_bootstrap_grpc_builder.cc` registers only then.
    pub(crate) composite_filter: bool,
    /// `GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION`, on unless set false: a
    /// cluster's `lrs_report_endpoint_metrics` picks the ORCA metrics load
    /// reports carry (gRFC A85). Off, the A64 behavior: every named metric,
    /// under its own name, as C++'s `lrs_client.cc` keeps it as a revert
    /// switch.
    pub(crate) orca_lrs_propagation: bool,
    /// `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING`: gRFC A88's data error
    /// handling (`fail_on_data_errors`, `resource_timer_is_transient_error`,
    /// errors the server reports for resources). Off, deletions follow A53,
    /// as C++'s `xds_bootstrap.cc` and `xds_client.cc` gate it.
    pub(crate) data_error_handling: bool,
    /// `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING`: gRFC A113's weighted
    /// shuffling in pick_first and normalized xDS endpoint weights
    /// (`pick_first.cc`, `cds.cc`).
    pub(crate) pf_weighted_shuffling: bool,
    /// `GRPC_EXPERIMENTAL_XDS_SNI`, on unless set false: gRFC A101's SNI
    /// fields of `UpstreamTlsContext` (`xds_cluster_parser.cc`).
    pub(crate) xds_sni: bool,
    /// `GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE`, A101's revert
    /// switch: with xDS credentials, send the channel's host as SNI when no
    /// SNI applies, as before A101 (`xds_credentials.cc`).
    pub(crate) use_channel_authority_if_no_sni: bool,
}

/// C++'s defaults: every guard off but the ORCA propagation and SNI ones.
impl Default for Experiments {
    fn default() -> Self {
        Experiments {
            rbac_audit_logging: false,
            http_connect: false,
            composite_filter: false,
            orca_lrs_propagation: true,
            data_error_handling: false,
            pf_weighted_shuffling: false,
            xds_sni: true,
            use_channel_authority_if_no_sni: false,
        }
    }
}

impl Experiments {
    /// Every guard that lets parsing accept more on; the ones that change
    /// how the client behaves (A88, A113, the A101 revert switch) keep
    /// C++'s defaults, and the tests of those features set them.
    #[cfg(test)]
    pub(crate) fn all() -> Self {
        Experiments {
            rbac_audit_logging: true,
            http_connect: true,
            composite_filter: true,
            ..Experiments::default()
        }
    }

    /// The guards the process environment sets.
    pub(crate) fn from_env() -> Self {
        // A value that isn't UTF-8 is set but not a boolean: off, as in C++.
        Self::from_vars(|name| std::env::var_os(name).map(|v| v.into_string().unwrap_or_default()))
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let on = |name: &str| enabled(var(name).as_deref(), false);
        Experiments {
            rbac_audit_logging: on("GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING"),
            http_connect: on("GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT"),
            composite_filter: on("GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER"),
            orca_lrs_propagation: enabled(
                var("GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION").as_deref(),
                true,
            ),
            data_error_handling: on("GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING"),
            pf_weighted_shuffling: on("GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING"),
            xds_sni: enabled(var("GRPC_EXPERIMENTAL_XDS_SNI").as_deref(), true),
            use_channel_authority_if_no_sni: on("GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE"),
        }
    }
}

/// C++'s `IsExperimentEnvVarEnabled`: `default` when unset; otherwise
/// `gpr_parse_bool_value`, which takes `true`, `yes` and `1` as on and
/// `false`, `no` and `0` as off, in any case. Anything else is off, even
/// when the default is on.
fn enabled(value: Option<&str>, default: bool) -> bool {
    let Some(value) = value else {
        return default;
    };
    ["true", "yes", "1"]
        .iter()
        .any(|on| value.eq_ignore_ascii_case(on))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_parse_as_cpp_does() {
        for (value, default, want) in [
            (None, false, false),
            (None, true, true),
            (Some("true"), false, true),
            (Some("YES"), false, true),
            (Some("1"), false, true),
            (Some("false"), true, false),
            (Some("No"), true, false),
            (Some("0"), true, false),
            (Some("on"), true, false),
            (Some(""), true, false),
        ] {
            assert_eq!(enabled(value, default), want, "{value:?} {default}");
        }
    }

    #[test]
    fn guards_come_from_their_variables() {
        assert_eq!(Experiments::from_vars(|_| None), Experiments::default());
        // Each guard is its own variable, with its own default.
        type Field = fn(&Experiments) -> bool;
        let guards: [(&str, Field, bool); 8] = [
            (
                "GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING",
                |e| e.rbac_audit_logging,
                false,
            ),
            (
                "GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT",
                |e| e.http_connect,
                false,
            ),
            (
                "GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER",
                |e| e.composite_filter,
                false,
            ),
            (
                "GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION",
                |e| e.orca_lrs_propagation,
                true,
            ),
            (
                "GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING",
                |e| e.data_error_handling,
                false,
            ),
            (
                "GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING",
                |e| e.pf_weighted_shuffling,
                false,
            ),
            ("GRPC_EXPERIMENTAL_XDS_SNI", |e| e.xds_sni, true),
            (
                "GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE",
                |e| e.use_channel_authority_if_no_sni,
                false,
            ),
        ];
        for (name, field, default) in guards {
            assert_eq!(field(&Experiments::default()), default, "{name}");
            for (value, want) in [
                ("true", true),
                ("YES", true),
                ("0", false),
                ("maybe", false),
            ] {
                let e = Experiments::from_vars(|n| (n == name).then(|| value.to_owned()));
                assert_eq!(field(&e), want, "{name}={value}");
                // The other guards keep their defaults.
                for (other, other_field, other_default) in guards {
                    if other != name {
                        assert_eq!(other_field(&e), other_default, "{name}={value}: {other}");
                    }
                }
            }
        }
        assert_eq!(
            Experiments::from_vars(|_| Some("true".into())),
            Experiments {
                rbac_audit_logging: true,
                http_connect: true,
                composite_filter: true,
                orca_lrs_propagation: true,
                data_error_handling: true,
                pf_weighted_shuffling: true,
                xds_sni: true,
                use_channel_authority_if_no_sni: true,
            }
        );
        let legacy = Experiments::from_vars(|name| {
            (name == "GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION").then(|| "false".into())
        });
        assert!(!legacy.orca_lrs_propagation);
        assert!(Experiments::default().orca_lrs_propagation);
        // Reading the real environment works (nothing here sets it).
        let _ = Experiments::from_env();
    }
}
