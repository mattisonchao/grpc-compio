use super::*;

// --- TLS from xDS credentials (gRFC A29) --------------------------------------

/// A CA and a server certificate it signed, written to files.
#[derive(Clone)]
struct Files {
    ca: String,
    /// A client certificate and key the CA signed.
    client: (String, String),
    dir: std::path::PathBuf,
}

fn files(test: &str) -> Files {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
    let key = || KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "xds test CA");
    let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
    let leaf_key = key();
    let leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &ca)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "grpc-compio-xds-server-{}-{test}",
        std::process::id()
    ));
    grpc_compio::rt::on_the_real_disk(|| std::fs::create_dir_all(&dir)).unwrap();
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(dir.join("cert.pem"), leaf.pem())).unwrap();
    grpc_compio::rt::on_the_real_disk(|| {
        std::fs::write(dir.join("key.pem"), leaf_key.serialize_pem())
    })
    .unwrap();
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(dir.join("ca.pem"), ca.pem())).unwrap();
    let client_key = key();
    let client = CertificateParams::new(vec!["client".to_owned()])
        .unwrap()
        .signed_by(&client_key, &ca)
        .unwrap();
    Files {
        ca: ca.pem(),
        client: (client.pem(), client_key.serialize_pem()),
        dir,
    }
}

impl Files {
    fn providers(&self) -> String {
        let p = |f: &str| self.dir.join(f).display().to_string();
        format!(
            r#""certs": {{"plugin_name": "file_watcher", "config": {{"certificate_file": "{}", "private_key_file": "{}", "ca_certificate_file": "{}", "refresh_interval": "60s"}}}}"#,
            p("cert.pem"),
            p("key.pem"),
            p("ca.pem")
        )
    }
}

#[test]
fn chains_take_tls_from_xds_credentials() {
    let files = files("tls");
    rt::test(|| {
        let providers = files.providers();
        let ca = files.ca.clone();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let server = start(&fake, &providers, |x| x.xds_credentials(true)).await;
            let mut secure = chain(
                "secure",
                None,
                &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
            );
            secure.transport_socket = Some(tls_socket(Some("certs"), None, false));
            let l = server_listener(
                "x",
                "127.0.0.1",
                u32::from(server.addr.port()),
                vec![],
                Some(secure),
            );
            set_listener(&store, &server.name, l);
            server.serving().await;
            let tls = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&ca)))
                .unwrap()
                .connect_lazy();
            assert_eq!(call(&tls, "/test.Svc/Get").await.unwrap(), 7);
            // Plaintext is refused by the TLS chain.
            assert_eq!(
                code(&channel(server.addr), "/test.Svc/Get").await,
                Code::Unavailable
            );
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

#[test]
fn without_xds_credentials_chains_use_the_fallback() {
    let files = files("fallback");
    rt::test(|| {
        let providers = files.providers();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let server = start(&fake, &providers, |x| x).await;
            let mut secure = chain(
                "secure",
                None,
                &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
            );
            secure.transport_socket = Some(tls_socket(Some("certs"), None, false));
            let l = server_listener(
                "x",
                "127.0.0.1",
                u32::from(server.addr.port()),
                vec![],
                Some(secure),
            );
            set_listener(&store, &server.name, l);
            server.serving().await;
            assert_eq!(
                call(&channel(server.addr), "/test.Svc/Get").await.unwrap(),
                7
            );
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

/// A TLS chain on the server under test, with these TLS settings.
fn tls_listener(
    server: &Running,
    socket: crate::pb::envoy::config::core::v3::TransportSocket,
) -> listener_pb::Listener {
    let mut secure = chain(
        "secure",
        None,
        &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
    );
    secure.transport_socket = Some(socket);
    server_listener(
        "x",
        "127.0.0.1",
        u32::from(server.addr.port()),
        vec![],
        Some(secure),
    )
}

fn tls_channel(addr: SocketAddr, files: &Files, with_cert: bool) -> Channel {
    let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&files.ca));
    if with_cert {
        tls = tls.identity(grpc_compio::transport::Identity::from_pem(
            &files.client.0,
            &files.client.1,
        ));
    }
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect_lazy()
}

/// `require_client_certificate`: clients without a certificate the
/// chain's CA signed are refused.
#[test]
fn a_chain_can_require_client_certificates() {
    let files = files("mtls");
    rt::test(|| {
        let files = files.clone();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let server = start(&fake, &files.providers(), |x| x.xds_credentials(true)).await;
            set_listener(
                &store,
                &server.name,
                tls_listener(&server, tls_socket(Some("certs"), Some("certs"), true)),
            );
            server.serving().await;
            assert_eq!(
                call(&tls_channel(server.addr, &files, true), "/test.Svc/Get")
                    .await
                    .unwrap(),
                7
            );
            assert_eq!(
                code(&tls_channel(server.addr, &files, false), "/test.Svc/Get").await,
                Code::Unavailable
            );
            // Not required: both are served.
            set_listener(
                &store,
                &server.name,
                tls_listener(&server, tls_socket(Some("certs"), Some("certs"), false)),
            );
            let until = rt::now() + WAIT;
            while code(&tls_channel(server.addr, &files, false), "/test.Svc/Get").await != Code::Ok
            {
                assert!(
                    rt::now() < until,
                    "the optional client certificate never applied"
                );
                rt::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(
                code(&tls_channel(server.addr, &files, true), "/test.Svc/Get").await,
                Code::Ok
            );
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

/// A chain whose certificates can't be loaded closes its connections
/// (gRFC A29: errors never fall back to plaintext); the server still
/// serves.
#[test]
fn a_chain_whose_certificates_cannot_load_refuses_connections() {
    let files = files("broken");
    rt::test(|| {
        let files = files.clone();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let providers = format!(
                r#"{}, "gone": {{"plugin_name": "file_watcher", "config": {{"certificate_file": "/no/such/cert.pem", "private_key_file": "/no/such/key.pem"}}}}"#,
                files.providers()
            );
            let server = start(&fake, &providers, |x| x.xds_credentials(true)).await;
            set_listener(
                &store,
                &server.name,
                tls_listener(&server, tls_socket(Some("gone"), None, false)),
            );
            server.serving().await;
            assert_eq!(
                code(&channel(server.addr), "/test.Svc/Get").await,
                Code::Unavailable
            );
            assert_eq!(
                code(&tls_channel(server.addr, &files, false), "/test.Svc/Get").await,
                Code::Unavailable
            );
            assert_eq!(server.status(), Some(ServingStatus::Serving));
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}
