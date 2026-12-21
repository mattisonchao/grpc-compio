use super::*;

#[test]
fn durations() {
    assert_eq!(parse_duration("600s"), Some(Duration::from_secs(600)));
    assert_eq!(parse_duration("1.5s"), Some(Duration::from_millis(1500)));
    assert_eq!(parse_duration("10"), None);
    assert_eq!(parse_duration("-1s"), None);
}

#[test]
fn instances_must_exist_and_be_file_watchers() {
    let bootstrap = Bootstrap::from_json(
            r#"{
                "xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}],
                "node": {"id": "n"},
                "certificate_providers": {
                    "other": {"plugin_name": "meshca", "config": {}},
                    "half": {"plugin_name": "file_watcher", "config": {"certificate_file": "/c"}},
                    "missing": {"plugin_name": "file_watcher", "config": {"ca_certificate_file": "/no/such/file"}},
                    "spiffe": {"plugin_name": "file_watcher", "config": {"spiffe_trust_bundle_map_file": "/no/such/bundle.json"}}
                }
            }"#,
        )
        .unwrap();
    let providers = Providers::new(bootstrap);
    let err = |name: &str| providers.get(name).err().unwrap();
    assert!(err("nope").contains("not in the bootstrap"));
    assert!(err("other").contains("not supported"));
    assert!(err("half").contains("both"));
    assert!(err("missing").contains("/no/such/file"));
    assert!(err("spiffe").contains("/no/such/bundle.json"));
}

/// A bootstrap whose `roots` instance watches a real CA file, and the
/// file, removed by the caller.
fn roots_bootstrap(test: &str) -> (Bootstrap, std::path::PathBuf) {
    let ca = rcgen::generate_simple_self_signed(vec!["ca".to_owned()]).unwrap();
    let path = std::env::temp_dir().join(format!(
        "grpc-compio-xds-certs-{}-{test}.pem",
        std::process::id()
    ));
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(&path, ca.cert.pem())).unwrap();
    let bootstrap = Bootstrap::from_json(&format!(
            r#"{{
                "xds_servers": [{{"server_uri": "x", "channel_creds": [{{"type": "insecure"}}]}}],
                "certificate_providers": {{
                    "roots": {{"plugin_name": "file_watcher", "config": {{"ca_certificate_file": {:?}}}}}
                }}
            }}"#,
            path.display().to_string()
        ))
        .unwrap();
    (bootstrap, path)
}

fn instance(name: &str) -> crate::resource::cluster::CertificateProviderInstance {
    crate::resource::cluster::CertificateProviderInstance {
        instance_name: name.to_owned(),
        certificate_name: String::new(),
    }
}

/// A server TLS whose client roots name an unknown instance fails.
#[test]
fn server_tls_rejects_unknown_client_roots() {
    let (bootstrap, path) = roots_bootstrap("server");
    let providers = Providers::new(bootstrap);
    let tls = DownstreamTls {
        identity: instance("roots"),
        client_roots: Some(instance("nope")),
        require_client_certificate: true,
    };
    let err = providers.server_tls(&tls).err().unwrap();
    grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&path)).unwrap();
    assert!(err.contains("\"nope\" is not in the bootstrap"), "{err}");
}

/// A client TLS whose identity names an unknown instance fails.
#[test]
fn client_tls_rejects_unknown_identity() {
    use crate::resource::cluster::{RootCerts, UpstreamTls};
    let (bootstrap, path) = roots_bootstrap("client");
    let providers = Providers::new(bootstrap);
    let tls = UpstreamTls {
        roots: RootCerts::Provider(instance("roots")),
        identity: Some(instance("nope")),
        san_matchers: Vec::new(),
        sni: String::new(),
        auto_host_sni: false,
        auto_sni_san_validation: false,
    };
    let err = providers.client_tls(&tls, None, false).err().unwrap();
    grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&path)).unwrap();
    assert!(err.contains("\"nope\" is not in the bootstrap"), "{err}");
}

/// Each xDS string matcher kind becomes the same SAN matcher.
#[test]
fn san_matchers_keep_their_kind() {
    use crate::resource::matcher::{Regex, StringMatch as M, StringMatcher};
    let cases: Vec<(M, bool, &str, &str)> = vec![
        (
            M::Prefix("spiffe://".into()),
            false,
            "spiffe://td",
            "http://td",
        ),
        (
            M::Suffix(".example".into()),
            true,
            "a.EXAMPLE",
            "a.example.com",
        ),
        (M::Contains("mid".into()), false, "a-mid-b", "a-b"),
        (M::Regex(Regex::new("a+b").unwrap()), false, "aab", "aabc"),
    ];
    for (pattern, ignore_case, yes, no) in cases {
        let m = san_matcher(&StringMatcher {
            pattern,
            ignore_case,
        });
        assert!(m.matches(yes), "{yes}");
        assert!(!m.matches(no), "{no}");
    }
}

/// Key material present on one side only is not the same.
#[test]
fn material_on_one_side_differs() {
    let m = Some(Arc::new(KeyMaterial::new()));
    assert!(!same(&m, &None));
    assert!(!same(&None, &m));
    assert!(same(&m, &m.clone()));
    assert!(same(&None, &None));
}

/// A refresh interval that is not a duration string is rejected.
#[test]
fn rejects_an_invalid_refresh_interval() {
    for v in [serde_json::json!("10"), serde_json::json!(5)] {
        let err = file_watcher(&serde_json::json!({ "refresh_interval": v }))
            .err()
            .unwrap();
        assert_eq!(err, format!("invalid refresh_interval {v}"));
    }
}

#[test]
fn sni_follows_a101s_order() {
    use crate::resource::cluster::UpstreamTls;
    let tls = |sni: &str, auto_host_sni| UpstreamTls {
        roots: crate::resource::cluster::RootCerts::System,
        identity: None,
        san_matchers: vec![],
        sni: sni.into(),
        auto_host_sni,
        auto_sni_san_validation: false,
    };
    assert_eq!(sni_for(&tls("s", true), "h.example:443"), Some("h.example"));
    assert_eq!(sni_for(&tls("s", true), ""), Some("s"));
    assert_eq!(sni_for(&tls("s", false), "h.example:443"), Some("s"));
    assert_eq!(sni_for(&tls("", true), ""), None);
    assert_eq!(sni_for(&tls("", false), "h"), None);
    for (hostname, host) in [
        ("h.example:443", "h.example"),
        ("h.example", "h.example"),
        ("[::1]:443", "::1"),
        ("[::1]", "::1"),
        ("::1", "::1"),
        ("[bad", "[bad"),
    ] {
        assert_eq!(host_of(hostname), host, "{hostname}");
    }
}
