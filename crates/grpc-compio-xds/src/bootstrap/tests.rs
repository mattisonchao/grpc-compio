use super::*;

const MINIMAL: &str = r#"{
        "xds_servers": [{"server_uri": "xds:443", "channel_creds": [{"type": "insecure"}]}]
    }"#;

fn err(text: &str) -> String {
    Bootstrap::from_json(text).unwrap_err().to_string()
}

#[test]
fn minimal_bootstrap_has_defaults() {
    let b = Bootstrap::from_json(MINIMAL).unwrap();
    assert_eq!(b.servers, vec![ServerConfig::insecure("xds:443")]);
    assert_eq!(b.node, Node::default());
    assert!(b.authorities.is_empty());
    assert!(b.certificate_providers.is_empty());
    assert_eq!(b.client_default_listener_resource_name_template, "%s");
    assert_eq!(b.server_listener_resource_name_template, None);
    assert_eq!(b.listener_resource_name("svc").unwrap(), "svc");
}

#[test]
fn full_bootstrap() {
    let b = Bootstrap::from_json(
            r#"{
            "xds_servers": [
                {"server_uri": "a:1",
                 "channel_creds": [{"type": "google_default"}, {"type": "insecure", "config": {}}],
                 "server_features": ["xds_v3", "ignore_resource_deletion", 7]},
                {"server_uri": "b:2", "channel_creds": [{"type": "insecure"}],
                 "server_features": ["trusted_xds_server"]}
            ],
            "node": {
                "id": "n1", "cluster": "c1",
                "locality": {"region": "r", "zone": "z", "sub_zone": "s"},
                "metadata": {"k": ["v", 1]},
                "user_agent_name": "ignored"
            },
            "authorities": {
                "auth.example": {
                    "client_listener_resource_name_template": "xdstp://auth.example/envoy.config.listener.v3.Listener/team/%s",
                    "xds_servers": [{"server_uri": "c:3", "channel_creds": [{"type": "insecure"}]}]
                },
                "empty": {}
            },
            "certificate_providers": {
                "default": {"plugin_name": "file_watcher", "config": {"certificate_file": "/c"}}
            },
            "client_default_listener_resource_name_template": "xdstp://auth.example/envoy.config.listener.v3.Listener/%s",
            "server_listener_resource_name_template": "grpc/server?xds.resource.listening_address=%s"
        }"#,
        )
        .unwrap();
    assert_eq!(b.servers.len(), 2);
    assert_eq!(b.servers[0].channel_creds, ChannelCreds::Insecure);
    assert!(b.servers[0].has_feature("ignore_resource_deletion"));
    assert!(b.servers[0].is_resource_deletion_ignored());
    assert!(b.servers[0].has_feature("xds_v3"));
    assert!(!b.servers[1].has_feature("ignore_resource_deletion"));
    assert!(!b.servers[0].is_trusted_xds_server());
    assert!(b.servers[1].is_trusted_xds_server());
    assert_eq!(b.node.id, "n1");
    assert_eq!(b.node.cluster, "c1");
    assert_eq!(
        b.node.locality,
        Some(NodeLocality {
            region: "r".into(),
            zone: "z".into(),
            sub_zone: "s".into()
        })
    );
    assert_eq!(b.node.metadata["k"], serde_json::json!(["v", 1]));
    assert_eq!(
        b.certificate_providers["default"].plugin_name,
        "file_watcher"
    );
    assert_eq!(
        b.certificate_providers["default"].config["certificate_file"],
        "/c"
    );
    assert_eq!(
        b.authorities["empty"].client_listener_resource_name_template,
        "xdstp://empty/envoy.config.listener.v3.Listener/%s"
    );
    assert_eq!(
        b.servers_for(Some("auth.example")).unwrap()[0].server_uri,
        "c:3"
    );
    assert_eq!(b.servers_for(Some("empty")).unwrap()[0].server_uri, "a:1");
    assert_eq!(b.servers_for(None).unwrap()[0].server_uri, "a:1");
    assert!(b.servers_for(Some("nope")).is_none());
    assert_eq!(
        b.server_listener_resource_name_template.as_deref(),
        Some("grpc/server?xds.resource.listening_address=%s")
    );

    // A47 names: xdstp templates percent-encode the target, keeping '/'.
    assert_eq!(
        b.listener_resource_name("svc/a b?c").unwrap(),
        "xdstp://auth.example/envoy.config.listener.v3.Listener/svc/a%20b%3Fc"
    );
    assert_eq!(
        b.listener_resource_name_for("auth.example", "svc").unwrap(),
        "xdstp://auth.example/envoy.config.listener.v3.Listener/team/svc"
    );
    assert_eq!(
        b.listener_resource_name_for("", "svc").unwrap(),
        "xdstp://auth.example/envoy.config.listener.v3.Listener/svc"
    );
    assert_eq!(
        b.listener_resource_name_for("unknown", "svc").unwrap_err(),
        ResourceNameError::UnknownAuthority("unknown".into())
    );
}

#[test]
fn old_style_template_does_not_encode() {
    let b = Bootstrap::from_json(
        r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}],
                "client_default_listener_resource_name_template": "prefix/%s"}"#,
    )
    .unwrap();
    assert_eq!(b.listener_resource_name("a b").unwrap(), "prefix/a b");
}

#[test]
fn invalid_bootstraps() {
    let cases: &[(&str, &str)] = &[
        ("not json", "not valid JSON"),
        ("[]", "must be a JSON object"),
        ("{}", "\"xds_servers\" is required"),
        (r#"{"xds_servers": []}"#, "must not be empty"),
        (r#"{"xds_servers": {}}"#, "must be an array"),
        (r#"{"xds_servers": [1]}"#, "must be an object"),
        (
            r#"{"xds_servers": [{"channel_creds": [{"type": "insecure"}]}]}"#,
            "no \"server_uri\"",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "", "channel_creds": [{"type": "insecure"}]}]}"#,
            "empty \"server_uri\"",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x"}]}"#,
            "no \"channel_creds\"",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "google_default"}]}]}"#,
            "no supported \"channel_creds\"",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"config": {}}]}]}"#,
            "no \"type\" string",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure", "config": 1}]}]}"#,
            "\"config\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}], "server_features": "a"}]}"#,
            "\"server_features\" must be an array",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": 1}"#,
            "\"node\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": {"id": 1}}"#,
            "\"id\" must be a string",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": {"metadata": []}}"#,
            "\"node.metadata\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "authorities": {"a": {"client_listener_resource_name_template": "xdstp://b/%s"}}}"#,
            "must start with \"xdstp://a/\"",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "certificate_providers": {"p": {}}}"#,
            "no \"plugin_name\"",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": {}}]}"#,
            "\"channel_creds\" must be an array",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [1]}]}"#,
            "each channel_creds entry must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "server_listener_resource_name_template": 1}"#,
            "\"server_listener_resource_name_template\" must be a string",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "authorities": []}"#,
            "\"authorities\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "authorities": {"a": 1}}"#,
            "authority \"a\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "certificate_providers": []}"#,
            "\"certificate_providers\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "certificate_providers": {"p": 1}}"#,
            "certificate provider \"p\" must be an object",
        ),
        (
            r#"{"xds_servers": [{"server_uri": "x", "channel_creds": [{"type": "insecure"}]}], "node": {"locality": 1}}"#,
            "\"node.locality\" must be an object",
        ),
    ];
    for (text, want) in cases {
        let got = err(text);
        assert!(got.contains(want), "{text}: got {got:?}, want {want:?}");
    }
}

#[test]
fn file_wins_over_inline_config() {
    let path = std::env::temp_dir().join(format!("gc-xds-bootstrap-{}", std::process::id()));
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(&path, MINIMAL)).unwrap();
    let b = Bootstrap::from_sources(Some(path.clone().into()), Some("garbage".into())).unwrap();
    assert_eq!(b.servers[0].server_uri, "xds:443");
    grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&path)).unwrap();

    let b = Bootstrap::from_sources(None, Some(MINIMAL.into())).unwrap();
    assert_eq!(b.servers.len(), 1);
    assert!(matches!(
        Bootstrap::from_sources(None, None),
        Err(BootstrapError::NotConfigured)
    ));
    assert!(matches!(
        Bootstrap::from_sources(Some(path.into()), None),
        Err(BootstrapError::Read { .. })
    ));
}

/// `from_env` reads the same two variables `from_sources` takes.
#[test]
fn from_env_reads_the_bootstrap_variables() {
    let want = Bootstrap::from_sources(
        std::env::var_os(BOOTSTRAP_FILE_ENV),
        std::env::var(BOOTSTRAP_CONFIG_ENV).ok(),
    );
    assert_eq!(format!("{:?}", Bootstrap::from_env()), format!("{want:?}"));
}

fn server_with(creds: &str) -> Result<ServerConfig, BootstrapError> {
    Bootstrap::from_json(&format!(
        r#"{{"xds_servers": [{{"server_uri": "xds:443", "channel_creds": {creds}}}],
                "node": {{"id": "n"}}}}"#
    ))
    .map(|b| b.servers[0].clone())
}

#[test]
fn tls_channel_creds() {
    // No config: default roots, no identity.
    let s = server_with(r#"[{"type": "tls"}]"#).unwrap();
    assert_eq!(s, ServerConfig::tls("xds:443", TlsCreds::default()));
    assert_eq!(
        TlsCreds::default().refresh_interval,
        Duration::from_secs(600)
    );
    let s = server_with(
        r#"[{"type": "tls", "config": {"ca_certificate_file": "/ca.pem",
                "certificate_file": "/c.pem", "private_key_file": "/k.pem",
                "refresh_interval": "30s"}}]"#,
    )
    .unwrap();
    let ChannelCreds::Tls(creds) = s.channel_creds else {
        panic!("{s:?}");
    };
    assert_eq!(creds.ca_certificate_file, Some(PathBuf::from("/ca.pem")));
    assert_eq!(creds.certificate_file, Some(PathBuf::from("/c.pem")));
    assert_eq!(creds.private_key_file, Some(PathBuf::from("/k.pem")));
    assert_eq!(creds.refresh_interval, Duration::from_secs(30));
    // The first supported entry wins: tls now, where insecure used to.
    let s = server_with(r#"[{"type": "google_default"}, {"type": "tls"}, {"type": "insecure"}]"#)
        .unwrap();
    assert!(matches!(s.channel_creds, ChannelCreds::Tls(_)));
}

#[test]
fn invalid_tls_channel_creds() {
    for (creds, want) in [
        (
            r#"[{"type": "tls", "config": {"certificate_file": "/c.pem"}}]"#,
            "both certificate_file and private_key_file",
        ),
        (
            r#"[{"type": "tls", "config": {"private_key_file": "/k.pem"}}]"#,
            "both certificate_file and private_key_file",
        ),
        (
            r#"[{"type": "tls", "config": {"ca_certificate_file": 1}}]"#,
            "\"ca_certificate_file\" must be a string",
        ),
        (
            r#"[{"type": "tls", "config": {"refresh_interval": "soon"}}]"#,
            "invalid tls channel_creds refresh_interval",
        ),
        (r#"[{"type": "tls", "config": []}]"#, "must be an object"),
    ] {
        let err = server_with(creds).unwrap_err().to_string();
        assert!(err.contains(want), "{creds}: {err}");
    }
}
