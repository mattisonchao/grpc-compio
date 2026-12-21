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
