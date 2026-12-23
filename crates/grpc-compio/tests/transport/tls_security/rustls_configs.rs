//! rustls configs built elsewhere, the connection gate, endpoint attributes, and native roots.

use super::*;

// --- rustls configs built elsewhere -----------------------------------------

use grpc_compio::transport::rustls as rtls;

/// rustls's ring provider, as grpc-compio uses (deprecated in rustls 0.23.48).
#[allow(deprecated)]
fn ring() -> Arc<rtls::crypto::CryptoProvider> {
    Arc::new(rtls::crypto::ring::default_provider())
}

fn roots(pki: &Pki) -> rtls::RootCertStore {
    let mut roots = rtls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(pki.ca.as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    roots
}

fn chain(pem: &Pem) -> Vec<CertificateDer<'static>> {
    CertificateDer::pem_slice_iter(pem.cert.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap()
}

fn private_key(pem: &Pem) -> rustls::pki_types::PrivateKeyDer<'static> {
    rustls::pki_types::PrivateKeyDer::from_pem_slice(pem.key.as_bytes()).unwrap()
}

/// A server certificate resolver that loads its key pair on every handshake,
/// as one that follows files on disk does, and counts the handshakes.
struct Rereading {
    pem: Pem,
    handshakes: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for Rereading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rereading")
            .field("handshakes", &self.handshakes)
            .finish_non_exhaustive()
    }
}

impl rtls::server::ResolvesServerCert for Rereading {
    fn resolve(
        &self,
        _hello: rtls::server::ClientHello<'_>,
    ) -> Option<Arc<rtls::sign::CertifiedKey>> {
        self.handshakes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key = ring()
            .key_provider
            .load_private_key(private_key(&self.pem))
            .ok()?;
        Some(Arc::new(rtls::sign::CertifiedKey::new(
            chain(&self.pem),
            key,
        )))
    }
}

/// A TLS 1.3 only server config with mutual TLS, a resolver that rereads its
/// key pair, and an ALPN list of its own.
fn custom_server(pki: &Pki, resolver: Arc<Rereading>) -> Arc<rtls::ServerConfig> {
    let verifier =
        rtls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots(pki)), ring())
            .build()
            .unwrap();
    let mut config = rtls::ServerConfig::builder_with_provider(ring())
        .with_protocol_versions(&[&rtls::version::TLS13])
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(resolver);
    config.alpn_protocols = vec![b"x-other".to_vec()];
    Arc::new(config)
}

fn custom_client(
    pki: &Pki,
    versions: &[&'static rtls::SupportedProtocolVersion],
) -> Arc<rtls::ClientConfig> {
    let mut config = rtls::ClientConfig::builder_with_provider(ring())
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots(pki))
        .with_client_auth_cert(chain(&pki.admin), private_key(&pki.admin))
        .unwrap();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(config)
}

#[test]
fn rustls_configs_from_elsewhere_with_a_cert_resolver_and_mtls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let resolver = Arc::new(Rereading {
                pem: pki.server.clone(),
                handshakes: Default::default(),
            });
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::from_rustls(custom_server(
                        &pki,
                        resolver.clone(),
                    )))
                    .unwrap(),
            )
            .await;
            let both = [&rtls::version::TLS12, &rtls::version::TLS13];
            let tls = || ClientTlsConfig::from_rustls(custom_client(&pki, &both));

            // Mutual TLS: each side sees the other's certificate, and the
            // channel is private enough for a bearer token.
            let credentials =
                ChannelCredentials::tls(tls()).call_credentials(BearerToken::new("t0ken").unwrap());
            let channel = endpoint(server.addr)
                .credentials(credentials)
                .unwrap()
                .connect_lazy();
            let response = Client::new(channel)
                .unary(Request::new(Empty {}), "/test.Whoami/Get", Codec::default())
                .await
                .unwrap();
            let server_leaf = response.peer_certs().unwrap()[0].to_vec();
            assert_eq!(server_leaf, pki.server.der());
            let reply = response.into_inner();
            assert_eq!(reply.auth, "tls/privacy");
            assert_eq!(reply.peer_cert, pki.admin.der());
            assert_eq!(reply.authorization, ["Bearer t0ken"]);

            // Each connection's handshake asks the resolver again.
            let again = whoami(tls_channel(server.addr, tls())).await.unwrap();
            assert_eq!(again.peer_cert, pki.admin.der());
            assert_eq!(
                resolver
                    .handshakes
                    .load(std::sync::atomic::Ordering::Relaxed),
                2
            );

            // The server's version range is its own: a TLS 1.2 client fails.
            let old = ClientTlsConfig::from_rustls(custom_client(&pki, &[&rtls::version::TLS12]));
            let refused = whoami(tls_channel(server.addr, old)).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
            server.shutdown().await;
        }
    });
}

#[test]
fn rustls_configs_replace_the_other_tls_settings() {
    let pki = Pki::new();
    let resolver = Arc::new(Rereading {
        pem: pki.server.clone(),
        handshakes: Default::default(),
    });
    let server = ServerTlsConfig::from_rustls(custom_server(&pki, resolver));
    assert!(
        Server::builder()
            .tls_config(server.clone().identity(pki.server.identity()))
            .is_err()
    );
    assert!(
        Server::builder()
            .tls_config(server.client_ca_root(pki.ca()))
            .is_err()
    );
    let client = ClientTlsConfig::from_rustls(custom_client(&pki, &[&rtls::version::TLS13]));
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    assert!(
        endpoint(addr)
            .tls_config(client.clone().ca_certificate(pki.ca()))
            .is_err()
    );
    assert!(
        endpoint(addr)
            .tls_config(client.identity(pki.user.identity()))
            .is_err()
    );
}

/// A connection gate picks TLS per connection: its own over a plaintext
/// server, or plaintext over a TLS server.
#[test]
fn the_connection_gate_picks_tls_per_connection() {
    use grpc_compio::server::__internal::Admission;
    use grpc_compio::server::IncomingConnection;
    use grpc_compio::transport::ServerTransportSecurity;
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let security = ServerTransportSecurity::new(
                ServerTlsConfig::new().identity(pki.server.identity()),
            )
            .unwrap();
            let server = start(
                Whoami,
                Server::builder().connection_gate(move |_: &IncomingConnection| {
                    Admission::serve().tls(&security)
                }),
            )
            .await;
            let tls = ClientTlsConfig::new().ca_certificate(pki.ca());
            assert_eq!(
                whoami(tls_channel(server.addr, tls)).await.unwrap().auth,
                "tls/privacy"
            );
            server.shutdown().await;

            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(pki.server.identity()))
                    .unwrap()
                    .connection_gate(|_: &IncomingConnection| Admission::serve().plaintext()),
            )
            .await;
            let plain = Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .connect_lazy();
            assert_eq!(whoami(plain).await.unwrap().auth, "insecure/none");
            server.shutdown().await;
        }
    });
}

/// Hands out one update, then nothing more.
struct OneUpdate(Option<grpc_compio::client::__internal::ResolverUpdate>);

impl grpc_compio::client::__internal::NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<grpc_compio::client::__internal::ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// A resolved endpoint that carries a `TransportSecurity` attribute is
/// dialed with it: per-endpoint TLS, as xDS sets it per cluster.
#[test]
fn an_endpoint_attribute_secures_its_subchannel() {
    use grpc_compio::client::__internal::{ResolvedEndpoint, ResolverUpdate};
    use grpc_compio::client::lb::Policy;
    use grpc_compio::transport::TransportSecurity;
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(pki.server.identity()))
                    .unwrap(),
            )
            .await;
            let security =
                TransportSecurity::new(ClientTlsConfig::new().ca_certificate(pki.ca())).unwrap();
            let balanced = |endpoint: ResolvedEndpoint| {
                Channel::balance_with(
                    Endpoint::from_static("http://localhost"),
                    OneUpdate(Some(ResolverUpdate::new([endpoint]))),
                    Policy::RoundRobin,
                )
            };
            let secured =
                balanced(ResolvedEndpoint::new([server.addr]).with_attribute(security.clone()));
            assert_eq!(whoami(secured).await.unwrap().auth, "tls/privacy");
            // Without the attribute, the template's plaintext fails.
            let plain = balanced(ResolvedEndpoint::new([server.addr]));
            assert!(whoami(plain).await.is_err());
            server.shutdown().await;
        }
    });
}

/// Native roots: the OS trust store, loaded once; with a CA of our own
/// as well, the config builds even where the OS has none.
#[test]
fn native_roots_add_the_os_trust_store() {
    let pki = Pki::new();
    let native = Endpoint::from_static("https://example.com")
        .tls_config(ClientTlsConfig::new().with_native_roots());
    if let Err(err) = &native {
        assert!(err.to_string().contains("trust store"), "{err}");
    }
    // Loaded once: a second build sees the same answer.
    let again = Endpoint::from_static("https://example.com")
        .tls_config(ClientTlsConfig::new().with_native_roots());
    assert_eq!(native.is_ok(), again.is_ok());
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(pki.server.identity()))
                    .unwrap(),
            )
            .await;
            // Our CA plus the OS's: our server is still trusted.
            let tls = ClientTlsConfig::new()
                .with_native_roots()
                .ca_certificate(pki.ca());
            assert_eq!(
                whoami(tls_channel(server.addr, tls)).await.unwrap().auth,
                "tls/privacy"
            );
            server.shutdown().await;
        }
    });
}
