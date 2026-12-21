//! CRL providers in TLS settings that can't be built, and how the settings
//! print with one.

use std::sync::Arc;

use grpc_compio::server::Server;
use grpc_compio::transport::{
    Certificate, ClientTlsConfig, Crl, CrlProvider, ServerTlsConfig, StaticCrlProvider,
};
use rcgen::{
    CertificateRevocationListParams, CertifiedIssuer, KeyIdMethod, KeyPair, SerialNumber,
    date_time_ymd,
};

use super::tls::ca;

/// `ca`'s DER CRL, revoking nothing.
fn crl_der(ca: &CertifiedIssuer<'static, KeyPair>) -> Vec<u8> {
    CertificateRevocationListParams {
        this_update: date_time_ymd(2025, 1, 1),
        next_update: date_time_ymd(2099, 1, 1),
        crl_number: SerialNumber::from(1u64),
        issuing_distribution_point: None,
        revoked_certs: Vec::new(),
        key_identifier_method: KeyIdMethod::Sha256,
    }
    .signed_by(ca)
    .unwrap()
    .der()
    .to_vec()
}

fn provider(crl: Crl) -> Arc<dyn CrlProvider> {
    Arc::new(StaticCrlProvider::new([crl]))
}

/// Both configs print their CRL provider by name.
#[test]
fn a_crl_provider_debugs_by_name() {
    let crl = Crl::from_der(crl_der(&ca("debug CRL CA"))).unwrap();
    let client = format!(
        "{:?}",
        ClientTlsConfig::new().crl_provider(provider(crl.clone()))
    );
    assert!(client.contains("crls: Some(CrlProvider)"), "{client}");
    let server = format!("{:?}", ServerTlsConfig::new().crl_provider(provider(crl)));
    assert!(server.contains("crls: Some(CrlProvider)"), "{server}");
}

/// With a CRL provider, a server still needs an identity.
#[test]
fn a_server_with_crls_and_no_identity_is_refused() {
    let crl = Crl::from_der(crl_der(&ca("no identity CRL CA"))).unwrap();
    let err = Server::builder()
        .tls_config(ServerTlsConfig::new().crl_provider(provider(crl)))
        .err()
        .unwrap();
    assert!(
        err.to_string().contains("a server needs an identity"),
        "{err}"
    );
}

/// A CRL that parses but that rustls can't use (version 1, where rustls
/// takes only version 2) fails the client's TLS settings.
#[test]
fn a_client_refuses_a_crl_rustls_cannot_use() {
    let ca = ca("v1 CRL CA");
    let mut der = crl_der(&ca);
    // The first INTEGER 1 is the version, right after the two SEQUENCE
    // headers: make it 0 (v1).
    let at = der
        .windows(3)
        .position(|w| w == [0x02, 0x01, 0x01])
        .unwrap();
    der[at + 2] = 0;
    let crl = Crl::from_der(der).unwrap();
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca.pem()))
        .crl_provider(provider(crl));
    let err = grpc_compio::client::Endpoint::from_static("https://localhost:1")
        .tls_config(tls)
        .unwrap_err();
    assert!(err.to_string().contains("UnsupportedCrlVersion"), "{err}");
}
