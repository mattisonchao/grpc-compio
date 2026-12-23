//! grpc-compio's client over TLS: mutual TLS, names, authority overrides, ALPN, a TLS proxy, timeouts, and configs refused up front.

use super::*;

// --- grpc-compio's client ---------------------------------------------------

#[test]
fn client_round_trip_over_tls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let c = client(server.addr, client_tls(&pki));
            let resp = echo(&c).await.unwrap();
            // The client sees the certificate the server presented.
            let chain = resp.peer_certs().expect("the server's certificates");
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            assert_eq!(resp.remote_addr(), Some(server.addr));
            assert_eq!(resp.into_inner().value, -1);
            // A wrapper around the channel sees them on the call.
            let stream =
                GrpcService::call(c.inner(), "/test.Svc/Echo", Request::new(()), usize::MAX)
                    .await
                    .unwrap();
            let chain = stream.peer_certs().unwrap();
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            drop(stream);
            // Again, on the same connection.
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            server.shutdown().await;
        }
    });
}

#[test]
fn client_mutual_tls_with_peer_certs() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let c = client(
                server.addr,
                client_tls(&pki).identity(pki.client.identity()),
            );
            let resp = echo(&c).await.unwrap();
            // Each side sees the other's certificate.
            let chain = resp.peer_certs().expect("the server's certificates");
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            let leaf = resp.metadata().get_bin("x-peer-cert-bin").unwrap();
            assert_eq!(leaf.to_bytes().unwrap().as_ref(), pki.client.der().as_ref());
            assert_eq!(resp.into_inner().value, 1);
            // Without an identity, the server refuses the client.
            let c = client(server.addr, client_tls(&pki));
            assert_eq!(echo(&c).await.unwrap_err().code(), Code::Unavailable);
            server.shutdown().await;
        }
    });
}

#[test]
fn client_refuses_a_server_of_another_ca() {
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let err = echo(&client(server.addr, client_tls(&other)))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message().contains("authentication handshake failed"),
                "{err:?}"
            );
            assert!(err.message().contains("UnknownIssuer"), "{err:?}");
            server.shutdown().await;
        }
    });
}

#[test]
fn client_domain_name_overrides_the_host() {
    let pki = Pki::with_server_names(&["elsewhere.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let err = echo(&client(server.addr, client_tls(&pki)))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            let c = client(
                server.addr,
                client_tls(&pki).domain_name("elsewhere.example"),
            );
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            server.shutdown().await;
        }
    });
}

/// The authority the server saw for one call on `c`, naming `authority`.
async fn authority_seen(c: &Client, authority: Option<&str>) -> Result<String, Status> {
    let mut req = Request::new(Num { value: 1 });
    if let Some(authority) = authority {
        req.set_authority(authority.parse().unwrap());
    }
    let resp = c
        .unary(req, "/test.Svc/Echo", ProstCodec::<Num, Num>::default())
        .await?;
    Ok(resp
        .metadata()
        .get("x-authority")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned())
}

#[test]
fn client_authority_overrides_keep_the_tls_name() {
    let pki = Pki::with_server_names(&["127.0.0.1", "tenant.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            // The channel's default authority changes only the header: the
            // handshake still checks the address the endpoint names.
            let endpoint = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .origin("http://virtual.example".parse().unwrap())
                .tls_config(client_tls(&pki))
                .unwrap();
            let c = Client::new(endpoint.connect_lazy());
            assert_eq!(authority_seen(&c, None).await.unwrap(), "virtual.example");
            // A call may name a host the server's certificate is valid for.
            assert_eq!(
                authority_seen(&c, Some("tenant.example:443"))
                    .await
                    .unwrap(),
                "tenant.example:443"
            );
            assert_eq!(
                authority_seen(&c, Some("127.0.0.1:1")).await.unwrap(),
                "127.0.0.1:1"
            );
            // Any other fails before it is sent, as in gRPC C++.
            let err = authority_seen(&c, Some("evil.example")).await.unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
            assert!(err.message().contains("evil.example"), "{err:?}");
            // The connection is fine for the calls that follow.
            assert_eq!(authority_seen(&c, None).await.unwrap(), "virtual.example");
            server.shutdown().await;
        }
    });
}

#[test]
fn client_authority_matches_the_domain_name() {
    let pki = Pki::with_server_names(&["elsewhere.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let c = client(
                server.addr,
                client_tls(&pki).domain_name("elsewhere.example"),
            );
            // Without an override, the address is the authority, as before.
            assert_eq!(
                authority_seen(&c, None).await.unwrap(),
                server.addr.to_string()
            );
            // The name the handshake checked is always allowed.
            assert_eq!(
                authority_seen(&c, Some("elsewhere.example")).await.unwrap(),
                "elsewhere.example"
            );
            server.shutdown().await;
        }
    });
}

#[test]
fn client_refuses_a_server_that_does_not_select_h2() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            // A TLS server with no ALPN at all.
            let config = rustls::ServerConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![pki.server.der()],
                    PrivateKeyDer::from_pem_slice(pki.server.key.as_bytes()).unwrap(),
                )
                .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
            let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let serving = rt::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                // The client may give up before the server's side is done.
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                // Hold the connection until the client gives up.
                let mut buf = [0u8; 64];
                while matches!(tls.read(&mut buf).await, Ok(n) if n > 0) {}
            });
            let err = echo(&client(addr, client_tls(&pki))).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message()
                    .contains("credentials: cannot check peer: missing selected ALPN property"),
                "{err:?}"
            );
            serving.await.unwrap();
        }
    });
}

#[test]
fn assume_http2_calls_through_a_tls_proxy_without_alpn() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(Svc, Server::builder()).await;
            let backend = server.addr;
            // A load balancer that ends TLS without ALPN and forwards the
            // bytes to a plaintext gRPC server.
            let config = rustls::ServerConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![pki.server.der()],
                    PrivateKeyDer::from_pem_slice(pki.server.key.as_bytes()).unwrap(),
                )
                .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
            let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let proxying = rt::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut tls = acceptor.accept(tcp).await.unwrap();
                assert_eq!(tls.get_ref().1.alpn_protocol(), None);
                let mut upstream = rt::TcpStream::connect(backend).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut upstream).await;
            });
            let assumed = client(addr, client_tls(&pki).assume_http2(true));
            assert_eq!(echo(&assumed).await.unwrap().into_inner().value, -1);
            drop(assumed);
            server.shutdown().await;
            proxying.await.unwrap();
        }
    });
}

#[test]
fn tls_handshake_timeout_fails_a_stalled_handshake() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            // A server that accepts TCP and never answers the ClientHello.
            let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let stalling = rt::spawn(async move {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                while matches!(tcp.read(&mut buf).await, Ok(n) if n > 0) {}
            });
            let limit = Duration::from_millis(300);
            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .connect_timeout(Duration::from_secs(20))
                .tls_handshake_timeout(limit)
                .tls_config(client_tls(&pki))
                .unwrap();
            assert_eq!(endpoint.get_tls_handshake_timeout(), Some(limit));
            let stalled = Client::new(endpoint.connect_lazy());
            let started = rt::now();
            let err = echo(&stalled).await.unwrap_err();
            let took = rt::now() - started;
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message()
                    .contains("the TLS handshake took longer than 300ms"),
                "{err:?}"
            );
            assert!(took >= limit && took < Duration::from_secs(5), "{took:?}");
            drop(stalled);
            stalling.await.unwrap();
        }
    });
}
#[test]
fn client_tls_against_a_plain_server_fails() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(Svc, Server::builder()).await;
            let err = echo(&client(server.addr, client_tls(&pki)))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            server.shutdown().await;
        }
    });
}

#[test]
fn client_https_without_a_tls_config_fails() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("https://{}", server.addr)).unwrap();
        let err = echo(&Client::new(endpoint.connect_lazy()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("TLS config"), "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn bad_client_configs_are_refused_up_front() {
    let pki = Pki::new();
    let endpoint = Endpoint::from_static("https://localhost:1");
    let no_ca = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().default_roots(false));
    assert!(matches!(no_ca, Err(Error::Tls(_))));
    let bad_ca = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem("junk")));
    assert!(matches!(bad_ca, Err(Error::Tls(_))));
    let bad_identity = endpoint
        .clone()
        .tls_config(client_tls(&pki).identity(Identity::from_pem(&pki.client.cert, "junk")));
    assert!(matches!(bad_identity, Err(Error::Tls(_))));
    let bad_name = endpoint.tls_config(client_tls(&pki).domain_name("not a name"));
    assert!(matches!(bad_name, Err(Error::Tls(_))));
}
