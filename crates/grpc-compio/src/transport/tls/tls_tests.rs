//! TLS settings built without the network: what `Debug` shows, rustls
//! configs from elsewhere with a key log, and the host check of a call.

use std::path::PathBuf;
use std::sync::Arc;

use rcgen::{CertificateParams, KeyPair, PKCS_ED25519};
use rustls::{ClientConfig, ServerConfig};

use super::*;

/// A self-signed certificate for `names` and its key, in PEM.
fn self_signed(names: &[&str]) -> (String, String) {
    let key = KeyPair::generate_for(&PKCS_ED25519).unwrap();
    let names = names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    let cert = CertificateParams::new(names)
        .unwrap()
        .self_signed(&key)
        .unwrap();
    (cert.pem(), key.serialize_pem())
}

/// A key log file of its own under the temporary directory.
fn key_log_file(test: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "grpc-compio-tls-unit-{}-{test}.log",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    path
}

/// `Debug` shows the certificate and settings, never a private key.
#[test]
fn debug_shows_no_private_key() {
    let (cert, key) = self_signed(&["localhost"]);
    let identity = Identity::from_pem(&cert, &key);
    let shown = format!("{identity:?}");
    assert!(shown.starts_with("Identity { cert: Certificate"), "{shown}");
    assert!(!shown.contains("PRIVATE KEY"), "{shown}");

    let store = Arc::new(CertificateStore::new(KeyMaterial::new()).unwrap());
    let server = ServerTlsConfig::new()
        .identity(identity.clone())
        .certificate_provider(store.clone());
    let shown = format!("{server:?}");
    assert!(shown.contains("Some(CertificateProvider)"), "{shown}");
    assert!(!shown.contains("PRIVATE KEY"), "{shown}");
    let built = ServerTlsConfig::new()
        .identity(identity)
        .handshake_timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    assert_eq!(format!("{built:?}"), "ServerTls { timeout: 3s, .. }");

    let client = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(&cert))
        .server_name_check(|_: &SubjectAltNames| true);
    let shown = format!("{client:?}");
    assert!(shown.contains("Some(ServerNameCheck)"), "{shown}");
    let security = TransportSecurity::new(client.domain_name("example.com")).unwrap();
    assert_eq!(
        format!("{security:?}"),
        "TransportSecurity { domain_name: Some(\"example.com\"), .. }"
    );
    let dialing = security.for_host("ignored").unwrap();
    assert_eq!(
        format!("{dialing:?}"),
        "ClientTls { server_name: DnsName(\"example.com\"), .. }"
    );
}

/// A CA certificate PEM whose contents aren't a certificate fails to
/// become a root.
#[test]
fn a_ca_that_is_not_a_certificate_is_refused() {
    let junk =
        Certificate::from_pem("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
    let err = junk.roots().unwrap_err();
    assert!(err.to_string().contains("invalid CA certificate"), "{err}");
}

fn ring_server(cert: &str, key: &str) -> Arc<ServerConfig> {
    let certs = CertificateDer::pem_slice_iter(cert.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap();
    let config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    Arc::new(config)
}

fn ring_client(ca: &str) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca.as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(config)
}

/// A rustls config from elsewhere still logs keys to a key log path: the
/// copy grpc-compio uses has the file as its key log.
#[test]
fn rustls_configs_from_elsewhere_take_the_key_log() {
    let (cert, key) = self_signed(&["localhost"]);
    let server_log = key_log_file("server");
    let server = ServerTlsConfig::from_rustls(ring_server(&cert, &key))
        .key_log_path(&server_log)
        .build()
        .unwrap();
    let shown = format!("{:?}", server.source.current().key_log);
    assert!(shown.contains("KeyLogFile"), "{shown}");

    let client_log = key_log_file("client");
    let client = TransportSecurity::new(
        ClientTlsConfig::from_rustls(ring_client(&cert)).key_log_path(&client_log),
    )
    .unwrap();
    let shown = format!("{:?}", client.source.current().key_log);
    assert!(shown.contains("KeyLogFile"), "{shown}");
    let _ = std::fs::remove_file(server_log);
    let _ = std::fs::remove_file(client_log);
}

/// `with_enabled_roots` trusts every set of roots the build has.
#[test]
fn enabled_roots_are_the_os_ones_and_the_bundled_ones() {
    let config = ClientTlsConfig::new().with_enabled_roots();
    assert!(config.native_roots);
    assert_eq!(config.webpki_roots(), cfg!(feature = "tls-webpki-roots"));
}

/// A transport security's key is the same for its clones, a reloading one
/// included, and differs between builds.
#[test]
fn a_reloading_transport_security_keeps_its_key_across_clones() {
    let (cert, _) = self_signed(&["localhost"]);
    let store = Arc::new(
        CertificateStore::new(KeyMaterial::new().with_roots(Certificate::from_pem(&cert))).unwrap(),
    );
    let config = ClientTlsConfig::new().certificate_provider(store);
    let security = TransportSecurity::new(config.clone()).unwrap();
    assert!(matches!(security.source, Source::Reloading(_)));
    assert_eq!(security.key(), security.clone().key());
    assert_ne!(
        security.key(),
        TransportSecurity::new(config).unwrap().key()
    );
}

/// A call's host other than the one the handshake checked is allowed only
/// when the server's leaf certificate is valid for it.
#[test]
fn another_host_needs_a_leaf_certificate_valid_for_it() {
    let (cert, _) = self_signed(&["localhost", "other.example"]);
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(&cert))
        .build("localhost")
        .unwrap();
    let chain = Arc::new(Certificate::from_pem(&cert).parse().unwrap());
    assert!(tls.allows_host("LOCALHOST", None));
    assert!(tls.allows_host("other.example", Some(&chain)));
    assert!(!tls.allows_host("third.example", Some(&chain)));
    // Not a server name at all.
    assert!(!tls.allows_host("not a host!", Some(&chain)));
    // No certificate from the server.
    assert!(!tls.allows_host("other.example", None));
    let empty = Arc::new(Vec::new());
    assert!(!tls.allows_host("other.example", Some(&empty)));
    // A leaf that doesn't parse.
    let junk = Arc::new(vec![CertificateDer::from(vec![0u8; 3])]);
    assert!(!tls.allows_host("other.example", Some(&junk)));
}
