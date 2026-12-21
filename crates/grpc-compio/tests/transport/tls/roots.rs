//! Trust roots and key logs.

use super::*;

// --- Trust roots ------------------------------------------------------------

#[test]
fn a_client_without_default_roots_needs_roots() {
    let endpoint = Endpoint::from_static("https://localhost:1");
    let Err(err) = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().default_roots(false))
    else {
        panic!("a client with no roots at all was built");
    };
    assert!(err.to_string().contains("default roots are off"), "{err}");
    // The provider's roots are the only ones: one with none fails too.
    let store = Arc::new(
        grpc_compio::transport::CertificateStore::new(grpc_compio::transport::KeyMaterial::new())
            .unwrap(),
    );
    let provider_only = endpoint.clone().tls_config(
        ClientTlsConfig::new()
            .certificate_provider(store)
            .default_roots(false),
    );
    assert!(matches!(provider_only, Err(Error::Tls(_))));
    // A rustls config of one's own says which roots it trusts.
    let pki = Pki::new();
    let own = ClientTlsConfig::from_rustls(Arc::new(client_config(&pki.ca, None, &[b"h2"])));
    for conflicting in [own.clone().with_native_roots(), own.default_roots(false)] {
        let err = endpoint.clone().tls_config(conflicting).unwrap_err();
        assert!(err.to_string().contains("replaces"), "{err}");
    }
}

/// Mozilla's roots don't include the test CA: alone they refuse the test
/// server, and next to its CA they change nothing.
#[cfg(feature = "tls-webpki-roots")]
#[test]
fn webpki_roots_are_added_to_the_given_ones() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let webpki_only = client(server.addr, ClientTlsConfig::new().with_webpki_roots());
            let err = echo(&webpki_only).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(err.message().contains("UnknownIssuer"), "{err:?}");
            let both = client(server.addr, client_tls(&pki).with_webpki_roots());
            assert_eq!(echo(&both).await.unwrap().into_inner().value, -1);
            server.shutdown().await;
        }
    });
}

// --- Key logs ---------------------------------------------------------------

#[test]
fn key_log_paths_get_both_sides_secrets() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (server_log, client_log) =
                (temp_file("server-keys.log"), temp_file("client-keys.log"));
            let _ = crate::common::real_fs::remove_file(&server_log);
            let _ = crate::common::real_fs::remove_file(&client_log);
            let server = start_tls(tls_server(&pki).key_log_path(&server_log)).await;
            let c = client(server.addr, client_tls(&pki).key_log_path(&client_log));
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            // TLS 1.3: the client and the server traffic secrets, the same on
            // both sides.
            let client_lines = key_log_lines(&client_log);
            let secrets = traffic_secrets(&client_lines);
            let labels: Vec<&str> = secrets.iter().map(|(l, _, _)| l.as_str()).collect();
            assert_eq!(
                labels,
                ["CLIENT_TRAFFIC_SECRET_0", "SERVER_TRAFFIC_SECRET_0"],
                "{client_lines:?}"
            );
            assert_eq!(traffic_secrets(&key_log_lines(&server_log)), secrets);
            // A client without a key log writes nothing; the server still logs.
            let plain = client(server.addr, client_tls(&pki));
            assert_eq!(echo(&plain).await.unwrap().into_inner().value, -1);
            assert_eq!(key_log_lines(&client_log), client_lines);
            assert_eq!(traffic_secrets(&key_log_lines(&server_log)).len(), 4);
            server.shutdown().await;
            let _ = crate::common::real_fs::remove_file(&server_log);
            let _ = crate::common::real_fs::remove_file(&client_log);
        }
    });
}

#[test]
fn an_unopenable_key_log_path_is_refused_up_front() {
    let pki = Pki::new();
    let path = temp_file("no-such-dir").join("keys.log");
    let err = Endpoint::from_static("https://localhost:1")
        .tls_config(client_tls(&pki).key_log_path(&path))
        .unwrap_err();
    assert!(err.to_string().contains("key log"), "{err}");
    let err = Server::builder()
        .tls_config(tls_server(&pki).key_log_path(&path))
        .unwrap_err();
    assert!(err.to_string().contains("key log"), "{err}");
}
