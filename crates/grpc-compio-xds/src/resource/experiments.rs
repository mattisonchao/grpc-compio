//! The environment-variable guards gRPC C++ still puts on some xDS
//! features: off unless set, read once when an [`XdsClient`] is built, and
//! parsed as C++'s `IsExperimentEnvVarEnabled` does.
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
}

/// C++'s defaults: every guard off but the ORCA propagation one.
impl Default for Experiments {
    fn default() -> Self {
        Experiments {
            rbac_audit_logging: false,
            http_connect: false,
            composite_filter: false,
            orca_lrs_propagation: true,
        }
    }
}

impl Experiments {
    /// Every guard on.
    #[cfg(test)]
    pub(crate) fn all() -> Self {
        Experiments {
            rbac_audit_logging: true,
            http_connect: true,
            composite_filter: true,
            orca_lrs_propagation: true,
        }
    }

    /// The guards the process environment sets.
    pub(crate) fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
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
        assert_eq!(
            Experiments::from_vars(|_| Some("true".into())),
            Experiments::all()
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
