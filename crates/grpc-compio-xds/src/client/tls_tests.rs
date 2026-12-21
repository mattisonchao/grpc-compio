//! `tls` channel credentials in the bootstrap (gRFC A65): the client
//! against a fake management server that takes TLS or mutual TLS. Runs on
//! compio and on compio-sim.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::rt;
use grpc_compio::transport::{Certificate, Identity, ServerTlsConfig};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};

use super::*;
use crate::bootstrap::Bootstrap;
use crate::resource::{Listener, ResourceType};
use crate::testing::*;

const LDS: ResourceType = ResourceType::Listener;

/// A CA, a server certificate for 127.0.0.1 and a client certificate, in
/// PEM files of their own.
#[derive(Clone)]
struct Pki {
    ca: String,
    server: (String, String),
    files: Files,
}

#[derive(Clone)]
struct Files {
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
}

fn pki(test: &str) -> Pki {
    let key = || KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, format!("a65 {test} CA"));
    let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
    let leaf = |names: &[&str]| {
        let params =
            CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>())
                .unwrap();
        let key = key();
        let cert = params.signed_by(&key, &ca).unwrap();
        (cert.pem(), key.serialize_pem())
    };
    let server = leaf(&["127.0.0.1", "localhost"]);
    let client = leaf(&["client"]);
    let file = |name: &str, contents: &str| {
        let path = std::env::temp_dir().join(format!(
            "grpc-compio-xds-a65-{}-{test}-{name}",
            std::process::id()
        ));
        rt::on_the_real_disk(|| std::fs::write(&path, contents)).unwrap();
        path
    };
    Pki {
        files: Files {
            ca: file("ca.pem", &ca.pem()),
            cert: file("client.pem", &client.0),
            key: file("client.key", &client.1),
        },
        ca: ca.pem(),
        server,
    }
}

fn server_tls(pki: &Pki) -> ServerTlsConfig {
    ServerTlsConfig::new().identity(Identity::from_pem(&pki.server.0, &pki.server.1))
}

fn path(p: &Path) -> String {
    p.display().to_string()
}

/// A client of `addr` whose bootstrap has `creds` as its channel_creds.
fn xds_client(addr: SocketAddr, creds: &str) -> XdsClient {
    let bootstrap = Bootstrap::from_json(&format!(
        r#"{{"xds_servers": [{{"server_uri": "{addr}", "channel_creds": {creds}}}],
            "node": {{"id": "test-node"}}}}"#
    ))
    .unwrap();
    XdsClient::builder(bootstrap)
        .does_not_exist_timeout(DNE)
        .initial_reconnect_backoff(Duration::from_millis(50))
        .build()
}

async fn update(w: &mut ResourceWatch<Listener>) -> WatchUpdate<Listener> {
    rt::timeout(WAIT, w.next())
        .await
        .expect("an update in time")
        .expect("an open watch")
}

/// Watches `l1` and answers it on the first stream: the resource arrives.
async fn receives_a_listener(fake: &Fake, client: &XdsClient) {
    let mut w = client.watch::<Listener>("l1");
    let mut s = fake.next_stream().await;
    assert_eq!(s.request().await.resource_names, vec!["l1"]);
    s.respond(LDS, "1", "a", vec![listener("l1", "route-1")]);
    assert!(matches!(update(&mut w).await, WatchUpdate::Resource(_)));
}

/// The message of `w`'s next update, which must be an error.
async fn error(w: &mut ResourceWatch<Listener>) -> String {
    match update(w).await {
        WatchUpdate::Error(e) => e.message().to_owned(),
        other => panic!("expected an error, got {other:?}"),
    }
}

#[test]
fn resources_come_over_tls() {
    let pki = pki("tls");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let fake = Fake::start_tls(server_tls(&pki)).await;
            let creds = format!(
                r#"[{{"type": "tls", "config": {{"ca_certificate_file": "{}"}}}}]"#,
                path(&pki.files.ca)
            );
            let client = xds_client(fake.addr(), &creds);
            receives_a_listener(&fake, &client).await;
            drop(client);
            fake.shutdown().await;
        }
    });
}

#[test]
fn resources_come_over_mutual_tls() {
    let pki = pki("mtls");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let fake =
                Fake::start_tls(server_tls(&pki).client_ca_root(Certificate::from_pem(&pki.ca)))
                    .await;
            let creds = format!(
                r#"[{{"type": "tls", "config": {{"ca_certificate_file": "{}",
                    "certificate_file": "{}", "private_key_file": "{}",
                    "refresh_interval": "60s"}}}}]"#,
                path(&pki.files.ca),
                path(&pki.files.cert),
                path(&pki.files.key)
            );
            let client = xds_client(fake.addr(), &creds);
            receives_a_listener(&fake, &client).await;
            drop(client);

            // Without a client certificate, the server refuses the client.
            let creds = format!(
                r#"[{{"type": "tls", "config": {{"ca_certificate_file": "{}"}}}}]"#,
                path(&pki.files.ca)
            );
            let refused = xds_client(fake.addr(), &creds);
            let mut w = refused.watch::<Listener>("l1");
            let message = error(&mut w).await;
            assert!(!message.is_empty());
            drop((w, refused));
            fake.shutdown().await;
        }
    });
}

#[test]
fn a_server_certificate_of_another_ca_fails_clearly() {
    let pki = pki("bad-server");
    let other = pki_other();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let fake = Fake::start_tls(server_tls(&pki)).await;
            let creds = format!(
                r#"[{{"type": "tls", "config": {{"ca_certificate_file": "{}"}}}}]"#,
                path(&other.files.ca)
            );
            let client = xds_client(fake.addr(), &creds);
            let mut w = client.watch::<Listener>("l1");
            let message = error(&mut w).await;
            assert!(
                message.contains("authentication handshake failed"),
                "{message}"
            );
            assert!(message.contains("UnknownIssuer"), "{message}");
            drop((w, client));
            fake.shutdown().await;
        }
    });
}

fn pki_other() -> Pki {
    pki("other")
}

#[test]
fn a_file_that_cant_be_read_fails_each_watch_with_the_reason() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let creds = r#"[{"type": "tls", "config": {"ca_certificate_file": "/no/such/ca.pem"}}]"#;
        let client = xds_client(fake.addr(), creds);
        let mut w = client.watch::<Listener>("l1");
        let message = error(&mut w).await;
        assert!(message.contains("TLS channel credentials"), "{message}");
        assert!(message.contains("/no/such/ca.pem"), "{message}");
        // So does LRS: it doesn't start.
        let loads = Rc::new(crate::lb::LoadStore::default());
        let _lrs = crate::lrs::LrsClient::start(&client, loads);
        drop((w, client));
        fake.shutdown().await;
    });
}

#[test]
fn tls_with_no_config_trusts_the_default_roots() {
    let pki = pki("default-roots");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            // The test CA isn't a default root: the handshake fails, which
            // shows TLS was used with roots of its own.
            let fake = Fake::start_tls(server_tls(&pki)).await;
            let client = xds_client(fake.addr(), r#"[{"type": "tls"}]"#);
            let mut w = client.watch::<Listener>("l1");
            let message = error(&mut w).await;
            // Or, on a host with no default roots, building the TLS fails.
            assert!(
                message.contains("authentication handshake failed")
                    || message.contains("no trust roots"),
                "{message}"
            );
            drop((w, client));
            fake.shutdown().await;
        }
    });
}

/// The channel to a TLS server, built without dialing: a client
/// certificate with the default roots, a server URI that is no URI (whose
/// calls fail), and a host that is no TLS server name (an error).
#[test]
fn tls_channels_for_odd_configs() {
    let pki = pki("channel-for");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = |uri: &str, config: &str| {
                Bootstrap::from_json(&format!(
                    r#"{{"xds_servers": [{{"server_uri": "{uri}",
                        "channel_creds": [{{"type": "tls", "config": {config}}}]}}]}}"#
                ))
                .unwrap()
                .servers
                .remove(0)
            };
            let identity_only = format!(
                r#"{{"certificate_file": "{}", "private_key_file": "{}"}}"#,
                path(&pki.files.cert),
                path(&pki.files.key)
            );
            assert!(channel_for(&server("x:1", &identity_only)).is_ok());
            assert!(channel_for(&server("not a uri", "{}")).is_ok());
            let error = channel_for(&server("bad-.example:1", "{}")).unwrap_err();
            assert!(error.contains("invalid server name"), "{error}");
        }
    });
    for file in [&pki.files.ca, &pki.files.cert, &pki.files.key] {
        let _ = rt::on_the_real_disk(|| std::fs::remove_file(file));
    }
}
