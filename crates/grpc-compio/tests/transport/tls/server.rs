//! The server over TLS: handshakes, mutual TLS and its refusals, ALPN, handshake timeouts, plain h2c, and configs refused up front.

use super::*;

// --- Tests ------------------------------------------------------------------

#[test]
fn round_trip_over_tls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"]))
                .await
                .unwrap();
            let answer = h2_call(io).await.unwrap();
            assert_eq!(answer.code(), Code::Ok);
            // No client CA: the server asks for no certificate.
            assert_eq!(answer.decoded::<Num>(), vec![Num { value: -1 }]);
            server.shutdown().await;
        }
    });
}

#[test]
fn mutual_tls_gives_the_handler_the_peer_certs() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let config = client_config(&pki.ca, Some(&pki.client), &[b"h2"]);
            let io = tls_connect(server.addr, config).await.unwrap();
            let answer = h2_call(io).await.unwrap();
            assert_eq!(answer.code(), Code::Ok);
            assert_eq!(answer.decoded::<Num>(), vec![Num { value: 1 }]);
            let leaf = answer.headers.get("x-peer-cert-bin").unwrap();
            let leaf = base64_decode(leaf.to_str().unwrap());
            assert_eq!(leaf, pki.client.der().as_ref());
            server.shutdown().await;
        }
    });
}

#[test]
fn mutual_tls_refuses_a_client_without_a_certificate() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            // TLS 1.3: the client's handshake may complete before the server
            // checks its (missing) certificate, so the refusal shows up on
            // the connection.
            let refused =
                match tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"])).await {
                    Err(_) => true,
                    Ok(io) => h2_call(io).await.is_err(),
                };
            assert!(refused);
            server.shutdown().await;
        }
    });
}

#[test]
fn optional_client_auth_takes_a_client_without_a_certificate() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki).client_auth_optional(true)).await;
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"]))
                .await
                .unwrap();
            let answer = h2_call(io).await.unwrap();
            assert_eq!(answer.decoded::<Num>(), vec![Num { value: -1 }]);
            server.shutdown().await;
        }
    });
}

#[test]
fn mutual_tls_refuses_a_client_certificate_of_another_ca() {
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let config = client_config(&pki.ca, Some(&other.client), &[b"h2"]);
            let refused = match tls_connect(server.addr, config).await {
                Err(_) => true,
                Ok(io) => h2_call(io).await.is_err(),
            };
            assert!(refused);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_server_certificate_of_another_ca_is_refused() {
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let config = client_config(&other.ca, None, &[b"h2"]);
            let error = tls_connect(server.addr, config).await.unwrap_err();
            assert!(error.to_string().contains("UnknownIssuer"), "{error}");
            server.shutdown().await;
        }
    });
}

#[test]
fn a_server_certificate_for_another_name_is_refused() {
    let pki = Pki::with_server_names(&["elsewhere.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let config = client_config(&pki.ca, None, &[b"h2"]);
            let error = tls_connect(server.addr, config).await.unwrap_err();
            assert!(error.to_string().contains("not valid for name"), "{error}");
            server.shutdown().await;
        }
    });
}

#[test]
fn a_client_without_alpn_h2_is_refused() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            // No ALPN at all: the handshake completes, then the server closes.
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[]))
                .await
                .unwrap();
            assert!(h2_call(io).await.is_err());
            // Another protocol only: rustls refuses it in the handshake.
            let config = client_config(&pki.ca, None, &[b"http/1.1"]);
            let refused = match tls_connect(server.addr, config).await {
                Err(_) => true,
                Ok(io) => h2_call(io).await.is_err(),
            };
            assert!(refused);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_client_that_sends_nothing_is_dropped_after_the_handshake_timeout() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let timeout = Duration::from_millis(300);
            let server = start_tls(tls_server(&pki).handshake_timeout(timeout)).await;
            let started = rt::now();
            let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            let mut buf = [0u8; 16];
            // The server closes the connection: the read ends (or fails).
            let read = rt::timeout(Duration::from_secs(10), tcp.read(&mut buf))
                .await
                .expect("the server should close the connection");
            assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
            assert!(rt::now() - started >= timeout);
            // The server still serves others.
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"]))
                .await
                .unwrap();
            assert_eq!(h2_call(io).await.unwrap().code(), Code::Ok);
            server.shutdown().await;
        }
    });
}

#[test]
fn plain_h2c_still_works_without_tls() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut send = connect(server.addr).await;
        let answer = call(
            &mut send,
            request("/test.Svc/Echo", &[]),
            framed_msg(&Num { value: 1 }),
        )
        .await;
        assert_eq!(answer.decoded::<Num>(), vec![Num { value: -1 }]);
        server.shutdown().await;
    });
}

#[test]
fn a_tls_server_refuses_plain_h2c() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server =
                start_tls(tls_server(&pki).handshake_timeout(Duration::from_millis(300))).await;
            let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            tcp.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
                .await
                .unwrap();
            let mut buf = [0u8; 64];
            // rustls reads the preface as a TLS record header and waits for
            // the rest, so the handshake times out; or it alerts. Never
            // HTTP/2.
            let read = tcp.read(&mut buf).await;
            if let Ok(n) = read {
                assert!(n == 0 || buf[0] == 0x15, "{:?}", &buf[..n]);
            }
            server.shutdown().await;
        }
    });
}

#[test]
fn bad_server_configs_are_refused_up_front() {
    let pki = Pki::new();
    let no_identity = Server::builder().tls_config(ServerTlsConfig::new());
    assert!(matches!(no_identity, Err(Error::Tls(_))));
    let bad_cert = Server::builder()
        .tls_config(ServerTlsConfig::new().identity(Identity::from_pem("junk", &pki.server.key)));
    assert!(matches!(bad_cert, Err(Error::Tls(_))));
    let bad_key = Server::builder()
        .tls_config(ServerTlsConfig::new().identity(Identity::from_pem(&pki.server.cert, "junk")));
    assert!(matches!(bad_key, Err(Error::Tls(_))));
    let wrong_key = Server::builder().tls_config(
        ServerTlsConfig::new().identity(Identity::from_pem(&pki.server.cert, &pki.client.key)),
    );
    assert!(matches!(wrong_key, Err(Error::Tls(_))));
    let bad_ca = Server::builder()
        .tls_config(tls_server(&pki).client_ca_root(Certificate::from_pem("-----BEGIN nothing")));
    assert!(matches!(bad_ca, Err(Error::Tls(_))));
}

/// gRPC's `-bin` metadata: standard base64, maybe without padding.
fn base64_decode(s: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(s.trim_end_matches('='))
        .unwrap()
}
