//! TLS trust beyond a CA: certificate revocation lists (gRFC A69) and
//! SPIFFE trust bundle maps (gRFC A87), on both sides of a call.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine;
use grpc_compio::rt;
use grpc_compio::transport::{
    Certificate, CertificateStore, ClientTlsConfig, Crl, DirectoryCrlProvider, KeyMaterial,
    PemFileWatcher, SanMatchers, ServerTlsConfig, SpiffeBundleMap, StaticCrlProvider,
};
use grpc_compio::{Code, authz::StringMatch};
use rcgen::{
    CertificateParams, CertificateRevocationListParams, CertifiedIssuer, KeyIdMethod, KeyPair,
    RevokedCertParams, SanType, SerialNumber, date_time_ymd,
};

use super::tls::{Pem, ca, client, echo, key, provider, start_tls};

type Ca = CertifiedIssuer<'static, KeyPair>;

/// A leaf of `ca` with serial `serial`, for `names` (DNS names and IPs) and
/// the URI SANs `uris`.
fn leaf(ca: &Ca, serial: u64, names: &[&str], uris: &[&str]) -> Pem {
    let mut params =
        CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    params.serial_number = Some(SerialNumber::from(serial));
    params.subject_alt_names.extend(
        uris.iter()
            .map(|uri| SanType::URI((*uri).try_into().unwrap())),
    );
    let key = key();
    let cert = params.signed_by(&key, ca).unwrap();
    Pem {
        cert: cert.pem(),
        key: key.serialize_pem(),
    }
}

/// A server leaf of `ca`.
fn server_leaf(ca: &Ca, serial: u64) -> Pem {
    leaf(ca, serial, &["localhost", "127.0.0.1"], &[])
}

/// `ca`'s PEM CRL revoking `serials`.
fn crl(ca: &Ca, number: u64, serials: &[u64]) -> String {
    CertificateRevocationListParams {
        this_update: date_time_ymd(2025, 1, 1),
        next_update: date_time_ymd(2099, 1, 1),
        crl_number: SerialNumber::from(number),
        issuing_distribution_point: None,
        revoked_certs: serials
            .iter()
            .map(|&serial| RevokedCertParams {
                serial_number: SerialNumber::from(serial),
                revocation_time: date_time_ymd(2025, 1, 1),
                reason_code: None,
                invalidity_date: None,
            })
            .collect(),
        key_identifier_method: KeyIdMethod::Sha256,
    }
    .signed_by(ca)
    .unwrap()
    .pem()
    .unwrap()
}

fn crls(pem: &str) -> Arc<StaticCrlProvider> {
    Arc::new(StaticCrlProvider::new(Crl::from_pem(pem).unwrap()))
}

/// A directory of its own under the system temp directory, removed on
/// drop.
struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new() -> TempDir {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "grpc-compio-tls-trust-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The bundle map JSON of `domains`, each with its CA.
fn bundle_map(domains: &[(&str, &Ca)]) -> String {
    let entries: Vec<String> = domains
        .iter()
        .map(|(domain, ca)| {
            let der = base64::engine::general_purpose::STANDARD.encode(ca.der());
            format!(
                r#""{domain}": {{"keys": [{{"kty": "EC", "use": "x509-svid", "x5c": ["{der}"]}}]}}"#
            )
        })
        .collect();
    format!(r#"{{"trust_domains": {{{}}}}}"#, entries.join(","))
}

// --- CRLs -------------------------------------------------------------------

#[test]
fn a_server_refuses_a_revoked_client_certificate() {
    let ca = ca("crl server CA");
    let server = server_leaf(&ca, 1);
    let (good, revoked) = (
        leaf(&ca, 2, &["client"], &[]),
        leaf(&ca, 3, &["client"], &[]),
    );
    let ca_pem = ca.pem();
    let list = crl(&ca, 1, &[3]);
    rt::test(|| {
        let (server, good, revoked, ca_pem, list) = (
            server.clone(),
            good.clone(),
            revoked.clone(),
            ca_pem.clone(),
            list.clone(),
        );
        async move {
            let running = start_tls(
                ServerTlsConfig::new()
                    .identity(server.identity())
                    .client_ca_root(Certificate::from_pem(&ca_pem))
                    .crl_provider(crls(&list)),
            )
            .await;
            let tls = || ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&ca_pem));
            let ok = client(running.addr, tls().identity(good.identity()));
            assert_eq!(echo(&ok).await.unwrap().into_inner().value, 1);
            let refused = client(running.addr, tls().identity(revoked.identity()));
            assert_eq!(echo(&refused).await.unwrap_err().code(), Code::Unavailable);
            running.shutdown().await;
        }
    });
}

#[test]
fn a_client_refuses_a_revoked_server_certificate() {
    let issuer = ca("crl client CA");
    let other = ca("crl other CA");
    let (good, revoked) = (server_leaf(&issuer, 10), server_leaf(&issuer, 11));
    let ca_pem = issuer.pem();
    let list = crl(&issuer, 1, &[11]);
    // Only another CA has a CRL: a certificate whose issuer has none
    // passes (A69 fails open).
    let unrelated = crl(&other, 1, &[10]);
    rt::test(|| {
        let (good, revoked, ca_pem, list, unrelated) = (
            good.clone(),
            revoked.clone(),
            ca_pem.clone(),
            list.clone(),
            unrelated.clone(),
        );
        async move {
            let good = start_tls(ServerTlsConfig::new().identity(good.identity())).await;
            let revoked = start_tls(ServerTlsConfig::new().identity(revoked.identity())).await;
            let tls = |pem: &str| {
                ClientTlsConfig::new()
                    .ca_certificate(Certificate::from_pem(&ca_pem))
                    .crl_provider(crls(pem))
            };
            let c = client(good.addr, tls(&list));
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            let c = client(revoked.addr, tls(&list));
            let err = echo(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(err.message().contains("Revoked"), "{err:?}");
            let c = client(revoked.addr, tls(&unrelated));
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            good.shutdown().await;
            revoked.shutdown().await;
        }
    });
}

#[test]
fn a_crl_reload_takes_effect_for_new_connections() {
    let ca = ca("crl reload CA");
    let server = server_leaf(&ca, 20);
    let ca_pem = ca.pem();
    let dir = TempDir::new();
    let clean = crl(&ca, 1, &[]);
    let revoking = crl(&ca, 2, &[20]);
    let path = dir.0.clone();
    rt::test(|| {
        let (server, ca_pem, clean, revoking, path) = (
            server.clone(),
            ca_pem.clone(),
            clean.clone(),
            revoking.clone(),
            path.clone(),
        );
        async move {
            // Each run (each compio-sim seed) starts from the clean CRL.
            rt::on_the_real_disk(|| std::fs::write(path.join("ca.crl"), &clean)).unwrap();
            let running = start_tls(ServerTlsConfig::new().identity(server.identity())).await;
            let provider = Arc::new(
                DirectoryCrlProvider::builder(&path)
                    .refresh_interval(Duration::ZERO)
                    .build()
                    .unwrap(),
            );
            let tls = ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&ca_pem))
                .crl_provider(provider);
            let c = client(running.addr, tls.clone());
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            rt::on_the_real_disk(|| std::fs::write(path.join("ca.crl"), &revoking)).unwrap();
            // The open connection stays; a new one is refused.
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            let c = client(running.addr, tls);
            assert_eq!(echo(&c).await.unwrap_err().code(), Code::Unavailable);
            running.shutdown().await;
        }
    });
    drop(dir);
}

#[test]
fn a_rustls_config_and_a_crl_provider_together_are_refused() {
    let list = crl(&ca("rustls crl CA"), 1, &[]);
    let rustls = Arc::new(
        rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth(),
    );
    let tls = ClientTlsConfig::from_rustls(rustls).crl_provider(crls(&list));
    let err = grpc_compio::client::Endpoint::from_static("https://localhost:1")
        .tls_config(tls)
        .unwrap_err();
    assert!(err.to_string().contains("crl_provider"), "{err}");
    let tls = ServerTlsConfig::from_rustls(Arc::new(
        rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(rustls::server::ResolvesServerCertUsingSni::new())),
    ))
    .spiffe_bundle_map(SpiffeBundleMap::from_json(r#"{"trust_domains": {}}"#).unwrap());
    let err = grpc_compio::server::Server::builder()
        .tls_config(tls)
        .err()
        .unwrap();
    assert!(err.to_string().contains("spiffe_bundle_map"), "{err}");
}

// --- SPIFFE -----------------------------------------------------------------

#[test]
fn a_server_verifies_clients_against_their_trust_domains_bundle() {
    let (a, b) = (ca("spiffe A"), ca("spiffe B"));
    let server = server_leaf(&a, 1);
    let map = bundle_map(&[("a.example", &a), ("b.example", &b)]);
    let in_a = leaf(&a, 2, &[], &["spiffe://a.example/client"]);
    let in_b = leaf(&b, 3, &[], &["spiffe://b.example/client"]);
    // Signed by A, claiming B's domain: B's bundle doesn't verify it.
    let wrong = leaf(&a, 4, &[], &["spiffe://b.example/client"]);
    let unknown = leaf(&a, 5, &[], &["spiffe://c.example/client"]);
    let no_id = leaf(&a, 6, &["client"], &[]);
    let a_pem = a.pem();
    rt::test(|| {
        let (server, map, a_pem) = (server.clone(), map.clone(), a_pem.clone());
        let clients = [
            (in_a.clone(), true),
            (in_b.clone(), true),
            (wrong.clone(), false),
            (unknown.clone(), false),
            (no_id.clone(), false),
        ];
        async move {
            let running = start_tls(
                ServerTlsConfig::new()
                    .identity(server.identity())
                    .spiffe_bundle_map(SpiffeBundleMap::from_json(&map).unwrap()),
            )
            .await;
            for (pem, accepted) in clients {
                let c = client(
                    running.addr,
                    ClientTlsConfig::new()
                        .ca_certificate(Certificate::from_pem(&a_pem))
                        .identity(pem.identity()),
                );
                match echo(&c).await {
                    Ok(resp) => {
                        assert!(accepted, "{}", pem.cert);
                        assert_eq!(resp.into_inner().value, 1);
                    }
                    Err(err) => {
                        assert!(!accepted, "{err:?}");
                        assert_eq!(err.code(), Code::Unavailable);
                    }
                }
            }
            // Without a certificate: refused, unless optional.
            let c = client(
                running.addr,
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&a_pem)),
            );
            assert_eq!(echo(&c).await.unwrap_err().code(), Code::Unavailable);
            running.shutdown().await;

            let running = start_tls(
                ServerTlsConfig::new()
                    .identity(server.identity())
                    .client_auth_optional(true)
                    .spiffe_bundle_map(SpiffeBundleMap::from_json(&map).unwrap()),
            )
            .await;
            let c = client(
                running.addr,
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&a_pem)),
            );
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            running.shutdown().await;
        }
    });
}

#[test]
fn a_client_verifies_the_server_against_its_trust_domains_bundle() {
    let (a, b) = (ca("spiffe client A"), ca("spiffe client B"));
    let map = bundle_map(&[("a.example", &a)]);
    // An SVID that also names the host, and one with the SPIFFE ID only.
    let named = leaf(
        &a,
        1,
        &["localhost", "127.0.0.1"],
        &["spiffe://a.example/server"],
    );
    let id_only = leaf(&a, 2, &[], &["spiffe://a.example/server"]);
    let foreign = leaf(
        &b,
        3,
        &["localhost", "127.0.0.1"],
        &["spiffe://b.example/server"],
    );
    rt::test(|| {
        let (map, named, id_only, foreign) =
            (map.clone(), named.clone(), id_only.clone(), foreign.clone());
        async move {
            let spiffe = || {
                ClientTlsConfig::new()
                    // Ignored: the bundle map replaces the roots.
                    .ca_certificate(Certificate::from_pem(foreign.cert.as_str()))
                    .spiffe_bundle_map(SpiffeBundleMap::from_json(&map).unwrap())
            };
            let named = start_tls(ServerTlsConfig::new().identity(named.identity())).await;
            let c = client(named.addr, spiffe());
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);

            // The host name is still checked; a SAN check that takes the
            // SPIFFE ID replaces it.
            let id_only = start_tls(ServerTlsConfig::new().identity(id_only.identity())).await;
            let c = client(id_only.addr, spiffe());
            assert_eq!(echo(&c).await.unwrap_err().code(), Code::Unavailable);
            let check = SanMatchers::new([StringMatch::exact("spiffe://a.example/server")]);
            let c = client(id_only.addr, spiffe().server_name_check(check));
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);

            let foreign = start_tls(ServerTlsConfig::new().identity(foreign.identity())).await;
            let c = client(foreign.addr, spiffe());
            let err = echo(&c).await.unwrap_err();
            assert!(err.message().contains("no trust bundle"), "{err:?}");
            named.shutdown().await;
            id_only.shutdown().await;
            foreign.shutdown().await;
        }
    });
}

#[test]
fn a_certificate_provider_can_hand_out_the_bundle_map() {
    let (a, b) = (ca("provider A"), ca("provider B"));
    let in_a = leaf(
        &a,
        1,
        &["localhost", "127.0.0.1"],
        &["spiffe://a.example/s"],
    );
    let in_b = leaf(
        &b,
        2,
        &["localhost", "127.0.0.1"],
        &["spiffe://b.example/s"],
    );
    let dir = TempDir::new();
    let map_file = dir.0.join("bundle.json");
    std::fs::write(&map_file, bundle_map(&[("a.example", &a)])).unwrap();
    let both = bundle_map(&[("a.example", &a), ("b.example", &b)]);
    rt::test(|| {
        let (in_a, in_b, map_file, both) =
            (in_a.clone(), in_b.clone(), map_file.clone(), both.clone());
        async move {
            let a = start_tls(ServerTlsConfig::new().identity(in_a.identity())).await;
            let b = start_tls(ServerTlsConfig::new().identity(in_b.identity())).await;
            // From a watched file.
            let watcher = PemFileWatcher::builder()
                .spiffe_bundle_map(&map_file)
                .build()
                .unwrap();
            let tls = ClientTlsConfig::new().certificate_provider(Arc::new(watcher));
            assert_eq!(
                echo(&client(a.addr, tls.clone()))
                    .await
                    .unwrap()
                    .into_inner()
                    .value,
                -1
            );
            assert!(echo(&client(b.addr, tls)).await.is_err());
            // From a store the application updates.
            let store = Arc::new(
                CertificateStore::new(KeyMaterial::new().with_spiffe_bundle_map(
                    SpiffeBundleMap::from_json(r#"{"trust_domains": {}}"#).unwrap(),
                ))
                .unwrap(),
            );
            let tls = ClientTlsConfig::new().certificate_provider(store.clone());
            assert!(echo(&client(b.addr, tls.clone())).await.is_err());
            store
                .update(
                    KeyMaterial::new()
                        .with_spiffe_bundle_map(SpiffeBundleMap::from_json(&both).unwrap()),
                )
                .unwrap();
            assert_eq!(
                echo(&client(b.addr, tls)).await.unwrap().into_inner().value,
                -1
            );
            a.shutdown().await;
            b.shutdown().await;
        }
    });
    drop(dir);
}
