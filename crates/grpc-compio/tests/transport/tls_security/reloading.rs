//! Certificate reloading: rotated identities and CAs apply to new connections, and PEM file watchers.

use super::*;

// --- Certificate reloading --------------------------------------------------

/// Calls in a loop on `channel` until `stop`, counting what succeeds and
/// failing on the first error.
fn load(channel: Channel, stop: Rc<Cell<bool>>, done: Rc<Cell<u32>>) -> rt::JoinHandle<()> {
    rt::spawn(async move {
        while !stop.get() {
            let reply = whoami(channel.clone()).await;
            if let Err(err) = reply {
                panic!("a call on an open connection failed: {err:?}");
            }
            done.set(done.get() + 1);
            rt::sleep(Duration::from_millis(1)).await;
        }
    })
}

/// The server's identity is replaced while calls run: connections already
/// open keep working, and new handshakes present the new certificate.
#[test]
fn a_rotated_server_certificate_is_used_by_new_connections_only() {
    let old = Pki::new();
    let new = Pki::new();
    rt::test(|| {
        let (old, new) = (old.clone(), new.clone());
        async move {
            let store = Arc::new(
                CertificateStore::new(KeyMaterial::new().with_identity(old.server.identity()))
                    .unwrap(),
            );
            let tls = ServerTlsConfig::new().certificate_provider(store.clone());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let trusts_old = || ClientTlsConfig::new().ca_certificate(old.ca());
            let trusts_new = || ClientTlsConfig::new().ca_certificate(new.ca());

            // Load on connections made before the rotation.
            let stop = Rc::new(Cell::new(false));
            let done = Rc::new(Cell::new(0));
            let mut loaders = Vec::new();
            for _ in 0..4 {
                let channel = tls_channel(server.addr, trusts_old());
                whoami(channel.clone()).await.unwrap();
                loaders.push(load(channel, stop.clone(), done.clone()));
            }
            assert!(
                whoami(tls_channel(server.addr, trusts_new()))
                    .await
                    .is_err()
            );
            rt::sleep(Duration::from_millis(20)).await;

            store
                .update(KeyMaterial::new().with_identity(new.server.identity()))
                .unwrap();
            let before = done.get();
            rt::sleep(Duration::from_millis(20)).await;
            // New connections get the new certificate.
            whoami(tls_channel(server.addr, trusts_new()))
                .await
                .unwrap();
            let err = whoami(tls_channel(server.addr, trusts_old()))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            rt::sleep(Duration::from_millis(20)).await;
            stop.set(true);
            for loader in loaders {
                loader.await.unwrap();
            }
            // The old connections kept serving through the rotation.
            assert!(done.get() > before, "{} then {}", before, done.get());
            server.shutdown().await;
        }
    });
}

/// The client CA of a mutual-TLS server is replaced: new handshakes verify
/// clients against the new CA.
#[test]
fn a_rotated_client_ca_applies_to_new_handshakes() {
    let old = Pki::new();
    let new = Pki::new();
    rt::test(|| {
        let (old, new) = (old.clone(), new.clone());
        async move {
            let store = Arc::new(
                CertificateStore::new(
                    KeyMaterial::new()
                        .with_identity(old.server.identity())
                        .with_roots(old.ca()),
                )
                .unwrap(),
            );
            let tls = ServerTlsConfig::new().certificate_provider(store.clone());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let client = |pki: &Pki| {
                ClientTlsConfig::new()
                    .ca_certificate(old.ca())
                    .identity(pki.admin.identity())
            };
            let open = tls_channel(server.addr, client(&old));
            assert_eq!(
                whoami(open.clone()).await.unwrap().peer_cert,
                old.admin.der()
            );
            assert!(
                whoami(tls_channel(server.addr, client(&new)))
                    .await
                    .is_err()
            );

            store
                .update(
                    KeyMaterial::new()
                        .with_identity(old.server.identity())
                        .with_roots(new.ca()),
                )
                .unwrap();
            assert_eq!(
                whoami(tls_channel(server.addr, client(&new)))
                    .await
                    .unwrap()
                    .peer_cert,
                new.admin.der()
            );
            assert!(
                whoami(tls_channel(server.addr, client(&old)))
                    .await
                    .is_err()
            );
            // The connection made before still works.
            assert_eq!(whoami(open).await.unwrap().peer_cert, old.admin.der());
            server.shutdown().await;
        }
    });
}

/// A client's certificate and trusted CAs are replaced: its next
/// connections present the new certificate.
#[test]
fn a_rotated_client_identity_is_presented_by_new_connections() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let tls = ServerTlsConfig::new()
                .identity(pki.server.identity())
                .client_ca_root(pki.ca());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let store = Arc::new(
                CertificateStore::new(
                    KeyMaterial::new()
                        .with_identity(pki.user.identity())
                        .with_roots(pki.ca()),
                )
                .unwrap(),
            );
            let endpoint = endpoint(server.addr)
                .tls_config(ClientTlsConfig::new().certificate_provider(store.clone()))
                .unwrap();
            let before = endpoint.connect_lazy();
            assert_eq!(
                whoami(before.clone()).await.unwrap().peer_cert,
                pki.user.der()
            );
            store
                .update(
                    KeyMaterial::new()
                        .with_identity(pki.admin.identity())
                        .with_roots(pki.ca()),
                )
                .unwrap();
            assert_eq!(
                whoami(endpoint.connect_lazy()).await.unwrap().peer_cert,
                pki.admin.der()
            );
            assert_eq!(whoami(before).await.unwrap().peer_cert, pki.user.der());
            server.shutdown().await;
        }
    });
}

/// A file per test, rewritten at the start of each run.
fn file(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "grpc-compio-tls-security-{}-{name}",
        std::process::id()
    ))
}

/// Certificates rotated on disk are picked up after the refresh interval,
/// while calls keep running.
#[test]
fn a_pem_file_watcher_picks_up_rotated_files() {
    let old = Pki::new();
    let new = Pki::new();
    rt::test(|| {
        let (old, new) = (old.clone(), new.clone());
        async move {
            let (cert, key) = (file("watch-cert.pem"), file("watch-key.pem"));
            crate::common::real_fs::write(&cert, &old.server.cert).unwrap();
            crate::common::real_fs::write(&key, &old.server.key).unwrap();
            let watcher = PemFileWatcher::builder()
                .identity(&cert, &key)
                .refresh_interval(Duration::from_secs(1))
                .build()
                .unwrap();
            let tls = ServerTlsConfig::new().certificate_provider(Arc::new(watcher));
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let trusts = |pki: &Pki| ClientTlsConfig::new().ca_certificate(pki.ca());

            let stop = Rc::new(Cell::new(false));
            let done = Rc::new(Cell::new(0));
            let channel = tls_channel(server.addr, trusts(&old));
            whoami(channel.clone()).await.unwrap();
            let loader = load(channel, stop.clone(), done.clone());

            // A rotation: the key first, then the certificate. Within the
            // interval nothing changes.
            crate::common::real_fs::write(&key, &new.server.key).unwrap();
            crate::common::real_fs::write(&cert, &new.server.cert).unwrap();
            whoami(tls_channel(server.addr, trusts(&old)))
                .await
                .unwrap();
            rt::sleep(Duration::from_millis(1100)).await;
            whoami(tls_channel(server.addr, trusts(&new)))
                .await
                .unwrap();
            assert!(
                whoami(tls_channel(server.addr, trusts(&old)))
                    .await
                    .is_err()
            );

            stop.set(true);
            loader.await.unwrap();
            assert!(done.get() > 0);
            server.shutdown().await;
            let _ = crate::common::real_fs::remove_file(&cert);
            let _ = crate::common::real_fs::remove_file(&key);
        }
    });
}

/// `Authenticated(None)` takes any TLS peer, with or without a
/// certificate, and no plaintext one.
#[test]
fn any_tls_peer_is_authenticated() {
    use grpc_compio::authz::{Permission, Principal, Rule};
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let policy = AuthorizationPolicy::new("tls-only").allow_rule(
                Rule::new("tls")
                    .principal(Principal::Authenticated(None))
                    .permission(Permission::Any),
            );
            let tls = ServerTlsConfig::new().identity(pki.server.identity());
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(tls)
                    .unwrap()
                    .authorization_policy(policy.clone()),
            )
            .await;
            let channel = tls_channel(server.addr, ClientTlsConfig::new().ca_certificate(pki.ca()));
            assert_eq!(call(channel, "/test.Whoami/Get").await, Code::Ok);
            server.shutdown().await;

            let plain = start(Whoami, Server::builder().authorization_policy(policy)).await;
            let channel = Endpoint::from_shared(format!("http://{}", plain.addr))
                .unwrap()
                .connect_lazy();
            assert_eq!(
                call(channel, "/test.Whoami/Get").await,
                Code::PermissionDenied
            );
            plain.shutdown().await;
        }
    });
}
