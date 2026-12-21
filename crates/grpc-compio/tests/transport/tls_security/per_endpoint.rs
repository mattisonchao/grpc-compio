//! Per-endpoint transport security (xDS, gRFC A29): SAN matchers in place of the host name check, shared by endpoints.

use super::*;

// --- Per-endpoint transport security (xDS, gRFC A29) -------------------------

/// A server whose certificate has only a SPIFFE ID: no host name check
/// could pass it, SAN matchers can.
#[test]
fn san_matchers_replace_the_host_name_check() {
    use grpc_compio::authz::StringMatch;
    use grpc_compio::transport::SanMatchers;
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            // The admin certificate: a URI SAN and nothing else.
            let tls = ServerTlsConfig::new().identity(pki.admin.identity());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let trusting = |ca: Certificate| ClientTlsConfig::new().ca_certificate(ca);

            // The usual check: 127.0.0.1 isn't in the certificate.
            assert!(
                whoami(tls_channel(server.addr, trusting(pki.ca())))
                    .await
                    .is_err()
            );
            let matching = SanMatchers::new([
                StringMatch::exact("spiffe://elsewhere"),
                StringMatch::prefix("spiffe://test.example/"),
            ]);
            let config = trusting(pki.ca()).server_name_check(matching.clone());
            whoami(tls_channel(server.addr, config)).await.unwrap();
            let wrong = SanMatchers::new([StringMatch::exact("spiffe://test.example/user")]);
            let config = trusting(pki.ca()).server_name_check(wrong);
            let err = whoami(tls_channel(server.addr, config)).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            // No matchers: any certificate the CA signed.
            let config = trusting(pki.ca()).server_name_check(SanMatchers::default());
            whoami(tls_channel(server.addr, config)).await.unwrap();
            // The chain is still checked.
            let config = trusting(other.ca()).server_name_check(matching);
            assert!(whoami(tls_channel(server.addr, config)).await.is_err());
            // Any check: a closure.
            let config = trusting(pki.ca()).server_name_check(
                |names: &grpc_compio::transport::SubjectAltNames| {
                    names.uris().iter().any(|u| u.ends_with("/admin"))
                },
            );
            whoami(tls_channel(server.addr, config)).await.unwrap();
            server.shutdown().await;
        }
    });
}

/// One transport security, built once from a certificate provider, dials
/// several endpoints; a rotation reaches every endpoint's new connections.
#[test]
fn transport_security_is_shared_by_endpoints() {
    use grpc_compio::authz::StringMatch;
    use grpc_compio::transport::{SanMatchers, TransportSecurity};
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let mtls = || {
                ServerTlsConfig::new()
                    .identity(pki.server.identity())
                    .client_ca_root(pki.ca())
            };
            let a = start(Whoami, Server::builder().tls_config(mtls()).unwrap()).await;
            let b = start(Whoami, Server::builder().tls_config(mtls()).unwrap()).await;
            let store = Arc::new(
                CertificateStore::new(
                    KeyMaterial::new()
                        .with_roots(pki.ca())
                        .with_identity(pki.user.identity()),
                )
                .unwrap(),
            );
            let security = TransportSecurity::new(
                ClientTlsConfig::new()
                    .certificate_provider(store.clone())
                    .server_name_check(SanMatchers::new([StringMatch::exact("localhost")])),
            )
            .unwrap();
            fn send<T: Send + Sync>(_: &T) {}
            send(&security);
            let channel = |addr: SocketAddr| {
                endpoint(addr)
                    .transport_security(&security)
                    .unwrap()
                    .connect_lazy()
            };
            for server in [&a, &b] {
                let reply = whoami(channel(server.addr)).await.unwrap();
                assert_eq!(reply.peer_cert, pki.user.der());
            }
            store
                .update(
                    KeyMaterial::new()
                        .with_roots(pki.ca())
                        .with_identity(pki.admin.identity()),
                )
                .unwrap();
            for server in [&a, &b] {
                let reply = whoami(channel(server.addr)).await.unwrap();
                assert_eq!(reply.peer_cert, pki.admin.der());
            }
            a.shutdown().await;
            b.shutdown().await;
        }
    });
}
