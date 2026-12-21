//! The environment (default roots and SSLKEYLOGFILE, in child processes) and handshake counts.

use super::*;

// --- The environment: default roots and SSLKEYLOGFILE -----------------------
//
// The environment is read once per process, so these run in a child process
// of this test binary with the variables set.

/// Set in the child: its test runs only there.
const CHILD: &str = "GRPC_COMPIO_TEST_TLS_ENV_CHILD";
const SERVER_CERT: &str = "GRPC_COMPIO_TEST_SERVER_CERT";
const SERVER_KEY: &str = "GRPC_COMPIO_TEST_SERVER_KEY";

/// Runs the test `name` of this module in a child process with `env`.
fn run_child(name: &str, env: &[(&str, &std::path::Path)]) {
    let module = module_path!().split_once("::").map_or("", |(_, m)| m);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([&format!("{module}::{name}"), "--exact", "--nocapture"])
        .env(CHILD, "1")
        .env_remove("SSLKEYLOGFILE")
        .env_remove("GRPC_NOT_USE_SYSTEM_SSL_ROOTS")
        .envs(env.iter().map(|(k, v)| (k, v.as_os_str())))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "the child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.contains("1 passed"),
        "the child ran no test:\n{stdout}"
    );
}

/// The default roots come from `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`, ahead of
/// the OS trust store; `SSLKEYLOGFILE` is used only when asked.
#[test]
fn the_environment_sets_default_roots_and_the_key_log() {
    let pki = Pki::new();
    let files = [
        (temp_file("env-ca.pem"), &pki.ca),
        (temp_file("env-server.pem"), &pki.server.cert),
        (temp_file("env-server.key"), &pki.server.key),
    ];
    for (path, pem) in &files {
        crate::common::real_fs::write(path, pem).unwrap();
    }
    let key_log = temp_file("env-keys.log");
    run_child(
        "environment_child",
        &[
            ("GRPC_DEFAULT_SSL_ROOTS_FILE_PATH", &files[0].0),
            (SERVER_CERT, &files[1].0),
            (SERVER_KEY, &files[2].0),
            ("SSLKEYLOGFILE", &key_log),
        ],
    );
    for (path, _) in &files {
        let _ = crate::common::real_fs::remove_file(path);
    }
    let _ = crate::common::real_fs::remove_file(&key_log);
}

#[test]
fn environment_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let read =
        |var: &str| crate::common::real_fs::read_to_string(std::env::var_os(var).unwrap()).unwrap();
    let identity = Identity::from_pem(read(SERVER_CERT), read(SERVER_KEY));
    let key_log = std::path::PathBuf::from(std::env::var_os("SSLKEYLOGFILE").unwrap());
    let other = Pki::new();
    rt::test(|| {
        let (identity, key_log, other) = (identity.clone(), key_log.clone(), other.clone());
        async move {
            let _ = crate::common::real_fs::remove_file(&key_log);
            let server = start_tls(ServerTlsConfig::new().identity(identity.clone())).await;
            // No roots given: the file's, which trust the server.
            let defaults = client(server.addr, ClientTlsConfig::new());
            assert_eq!(echo(&defaults).await.unwrap().into_inner().value, -1);
            // Given roots replace the defaults.
            let given = client(server.addr, client_tls(&other));
            assert_eq!(echo(&given).await.unwrap_err().code(), Code::Unavailable);
            // SSLKEYLOGFILE is set, but nothing asked for a key log.
            assert!(
                !crate::common::real_fs::exists(&key_log),
                "keys were logged without use_key_log"
            );
            server.shutdown().await;

            let server = start_tls(ServerTlsConfig::new().identity(identity).use_key_log()).await;
            let logged = client(server.addr, ClientTlsConfig::new().use_key_log());
            assert_eq!(echo(&logged).await.unwrap().into_inner().value, -1);
            // Both sides logged the one handshake's secrets.
            let secrets = traffic_secrets(&key_log_lines(&key_log));
            assert_eq!(secrets.len(), 4, "{secrets:?}");
            assert_eq!(secrets[0], secrets[1]);
            assert_eq!(secrets[2], secrets[3]);
            server.shutdown().await;
        }
    });
    let _ = crate::common::real_fs::remove_file(&key_log);
}

/// An empty OS trust store isn't an error while other roots are given:
/// only a config left with no roots at all fails, naming what it tried.
#[test]
fn native_roots_with_an_empty_os_store_use_the_other_roots() {
    let pki = Pki::new();
    let ca = temp_file("empty-store-ca.pem");
    std::fs::write(&ca, &pki.ca).unwrap();
    let empty_file = temp_file("empty-store.pem");
    std::fs::write(&empty_file, "").unwrap();
    let empty_dir = temp_file("empty-store-dir");
    std::fs::create_dir_all(&empty_dir).unwrap();
    run_child(
        "empty_os_store_child",
        &[
            ("SSL_CERT_FILE", &empty_file),
            ("SSL_CERT_DIR", &empty_dir),
            (SERVER_CERT, &ca),
        ],
    );
    let _ = std::fs::remove_file(&ca);
    let _ = std::fs::remove_file(&empty_file);
    let _ = std::fs::remove_dir(&empty_dir);
}

/// An OS trust store whose only certificate rustls can't use: the store
/// loads without an error, the certificate is skipped, and a config with no
/// other roots fails saying the given roots hold no usable certificate
/// (#185).
#[test]
fn native_roots_with_only_unusable_certificates_fail() {
    let bad_file = temp_file("unusable-store.pem");
    std::fs::write(
        &bad_file,
        "-----BEGIN CERTIFICATE-----\nAAECAwQFBgcICQ==\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let empty_dir = temp_file("unusable-store-dir");
    std::fs::create_dir_all(&empty_dir).unwrap();
    run_child(
        "unusable_os_store_child",
        &[("SSL_CERT_FILE", &bad_file), ("SSL_CERT_DIR", &empty_dir)],
    );
    let _ = std::fs::remove_file(&bad_file);
    let _ = std::fs::remove_dir(&empty_dir);
}

#[test]
fn unusable_os_store_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let err = Endpoint::from_static("https://localhost:1")
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("the given roots have no usable certificate"),
        "{err}"
    );
}

#[test]
fn empty_os_store_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let ca = std::fs::read_to_string(std::env::var_os(SERVER_CERT).unwrap()).unwrap();
    let with_ca = Endpoint::from_static("https://localhost:1").tls_config(
        ClientTlsConfig::new()
            .with_native_roots()
            .ca_certificate(Certificate::from_pem(ca)),
    );
    assert!(with_ca.is_ok(), "{:?}", with_ca.err());
    #[cfg(feature = "tls-webpki-roots")]
    {
        let with_webpki = Endpoint::from_static("https://localhost:1").tls_config(
            ClientTlsConfig::new()
                .with_native_roots()
                .with_webpki_roots(),
        );
        assert!(with_webpki.is_ok(), "{:?}", with_webpki.err());
    }
    let err = Endpoint::from_static("https://localhost:1")
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .unwrap_err();
    let err = err.to_string();
    assert!(err.contains("no trust roots"), "{err}");
    assert!(err.contains("OS trust store"), "{err}");
}

/// Waits until `recorder` has a recording of `name`, and returns them all.
async fn handshakes(
    recorder: &grpc_compio::metrics::TestRecorder,
    name: &str,
    at_least: usize,
) -> Vec<grpc_compio::metrics::TestRecord> {
    for _ in 0..500 {
        if recorder.of(name).len() >= at_least {
            break;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    recorder.of(name)
}

/// gRFC A118: both sides count each TLS handshake with its result, and
/// whether it resumed a session.
#[test]
fn tls_handshakes_are_counted() {
    use grpc_compio::metrics::TestRecorder;

    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let at_server = Arc::new(TestRecorder::default());
            let builder = Server::builder()
                .tls_config(tls_server(&pki))
                .unwrap()
                .metrics_recorder(at_server.clone());
            let server = start(Svc, builder).await;
            let at_client = Arc::new(TestRecorder::default());
            let endpoint = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .tls_config(client_tls(&pki))
                .unwrap()
                .metrics_recorder(at_client.clone())
                .metrics_target("dns:///tls.example");
            let c = Client::new(endpoint.clone().connect_lazy());
            echo(&c).await.unwrap();
            let [ok] = &at_client.of("grpc.client.tls.handshakes")[..] else {
                panic!("{:?}", at_client.take())
            };
            assert_eq!(ok.labels, ["dns:///tls.example", "SUCCESS"]);
            assert_eq!(ok.optional_labels, ["FULL_HANDSHAKE", "", ""]);
            let at = handshakes(&at_server, "grpc.server.tls.handshakes", 1).await;
            assert_eq!(at[0].labels, ["SUCCESS"]);
            assert_eq!(at[0].optional_labels, ["FULL_HANDSHAKE"]);

            // Another connection with the same TLS config resumes the
            // session.
            let again = Client::new(endpoint.connect_lazy());
            echo(&again).await.unwrap();
            let resumed = at_client.of("grpc.client.tls.handshakes");
            assert_eq!(resumed.len(), 2);
            assert_eq!(resumed[1].optional_labels[0], "RESUMED_HANDSHAKE");
            let at = handshakes(&at_server, "grpc.server.tls.handshakes", 2).await;
            assert_eq!(at[1].optional_labels, ["RESUMED_HANDSHAKE"]);

            // A server certificate of an unknown CA: the client says so; the
            // server sees the client hang up.
            at_client.take();
            at_server.take();
            let wrong = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .tls_config(client_tls(&other))
                .unwrap()
                .metrics_recorder(at_client.clone());
            let bad = Client::new(wrong.connect_lazy());
            assert_eq!(echo(&bad).await.unwrap_err().code(), Code::Unavailable);
            let failed = at_client.of("grpc.client.tls.handshakes");
            assert_eq!(failed[0].labels[1], "CERTIFICATE_AUTHORITY_INVALID");
            assert_eq!(failed[0].optional_labels[0], "FULL_HANDSHAKE");
            let at = handshakes(&at_server, "grpc.server.tls.handshakes", 1).await;
            assert_eq!(at[0].labels, ["PEER_CONNECTION_CLOSED"]);
            for c in [c, again, bad] {
                c.inner().close();
            }
            server.shutdown().await;
        }
    });
}
