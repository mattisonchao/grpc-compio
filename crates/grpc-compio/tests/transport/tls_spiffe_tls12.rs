//! SPIFFE bundle maps (gRFC A87) over TLS 1.2: the peer's handshake
//! signature is checked by the SPIFFE verifier on either side.

use std::sync::Arc;

use base64::Engine;
use grpc_compio::rt;
use grpc_compio::transport::{ClientTlsConfig, ServerTlsConfig, SpiffeBundleMap};
use rcgen::{CertificateParams, CertifiedIssuer, KeyPair, SanType};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use super::tls::{Pem, ca, client, echo, key, provider, start_tls};

type Ca = CertifiedIssuer<'static, KeyPair>;

/// A leaf of `ca` for `names` with the SPIFFE ID `id`.
fn svid(ca: &Ca, names: &[&str], id: &str) -> Pem {
    let mut params =
        CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    params
        .subject_alt_names
        .push(SanType::URI(id.try_into().unwrap()));
    let key = key();
    let cert = params.signed_by(&key, ca).unwrap();
    Pem {
        cert: cert.pem(),
        key: key.serialize_pem(),
    }
}

/// The bundle map with `ca` for `a.example`.
fn bundle_map(ca: &Ca) -> SpiffeBundleMap {
    let der = base64::engine::general_purpose::STANDARD.encode(ca.der());
    SpiffeBundleMap::from_json(format!(
        r#"{{"trust_domains": {{"a.example": {{"keys": [{{"use": "x509-svid", "x5c": ["{der}"]}}]}}}}}}"#
    ))
    .unwrap()
}

fn chain_and_key(pem: &Pem) -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
    (
        vec![CertificateDer::from_pem_slice(pem.cert.as_bytes()).unwrap()],
        PrivateKeyDer::from_pem_slice(pem.key.as_bytes()).unwrap(),
    )
}

/// A server with a bundle map takes a TLS 1.2 client's SVID.
#[test]
fn a_server_verifies_a_tls12_clients_svid() {
    let a = ca("tls12 server side");
    let server = svid(&a, &["localhost", "127.0.0.1"], "spiffe://a.example/server");
    let client_svid = svid(&a, &[], "spiffe://a.example/client");
    let map = bundle_map(&a);
    let mut roots = rustls::RootCertStore::empty();
    roots.add(a.der().clone()).unwrap();
    rt::test(|| {
        let (server, client_svid, map, roots) = (
            server.clone(),
            client_svid.clone(),
            map.clone(),
            roots.clone(),
        );
        async move {
            let running = start_tls(
                ServerTlsConfig::new()
                    .identity(server.identity())
                    .spiffe_bundle_map(map),
            )
            .await;
            let (chain, key) = chain_and_key(&client_svid);
            let tls12 = rustls::ClientConfig::builder_with_provider(provider())
                .with_protocol_versions(&[&rustls::version::TLS12])
                .unwrap()
                .with_root_certificates(roots)
                .with_client_auth_cert(chain, key)
                .unwrap();
            let c = client(
                running.addr,
                ClientTlsConfig::from_rustls(Arc::new(tls12)).domain_name("localhost"),
            );
            // The handler saw one client certificate.
            assert_eq!(echo(&c).await.unwrap().into_inner().value, 1);
            running.shutdown().await;
        }
    });
}

/// A client with a bundle map takes a TLS 1.2 server's SVID.
#[test]
fn a_client_verifies_a_tls12_servers_svid() {
    let a = ca("tls12 client side");
    let server = svid(&a, &["localhost", "127.0.0.1"], "spiffe://a.example/server");
    let map = bundle_map(&a);
    rt::test(|| {
        let (server, map) = (server.clone(), map.clone());
        async move {
            let (chain, key) = chain_and_key(&server);
            let tls12 = rustls::ServerConfig::builder_with_provider(provider())
                .with_protocol_versions(&[&rustls::version::TLS12])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(chain, key)
                .unwrap();
            let running = start_tls(ServerTlsConfig::from_rustls(Arc::new(tls12))).await;
            let c = client(running.addr, ClientTlsConfig::new().spiffe_bundle_map(map));
            // No client certificate.
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            running.shutdown().await;
        }
    });
}
