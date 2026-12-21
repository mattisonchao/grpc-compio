//! HTTP/2 beside HTTP/1.1, an idle connection at shutdown, and HTTP/1.1 over TLS by ALPN.

use super::*;

#[test]
fn http2_clients_still_work_with_http1_accepted() {
    rt::test(|| async {
        let server = start_web().await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let client = Client::new(channel);
        let response = client
            .unary(
                Request::new(Num { value: 11 }),
                "/test.Echo/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(response.into_inner().value, 11);
        server.stop.fire();
    });
}

#[test]
fn grpc_web_over_http2() {
    rt::test(|| async {
        // HTTP/1.1 isn't needed for grpc-web over HTTP/2.
        let server = start(Server::builder().http_adapter(GrpcWebLayer::new())).await;
        let io = rt::TcpStream::connect(server.addr).await.unwrap();
        let (h2, conn) = h2::client::handshake(io).await.unwrap();
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let mut h2 = h2.ready().await.unwrap();
        for (text, content_type) in [
            (false, "application/grpc-web"),
            (true, "application/grpc-web-text"),
        ] {
            let request = http::Request::post(format!("http://{}/test.Echo/Count", server.addr))
                .header("content-type", content_type)
                .body(())
                .unwrap();
            let (response, mut send) = h2.send_request(request, false).unwrap();
            send.send_data(Bytes::from(web_body(2, text)), true)
                .unwrap();
            let response = response.await.unwrap();
            assert_eq!(response.headers()["content-type"], content_type);
            let mut body = response.into_body();
            let mut bytes = BytesMut::new();
            while let Some(data) = body.data().await {
                let data = data.unwrap();
                let _ = body.flow_control().release_capacity(data.len());
                bytes.put_slice(&data);
            }
            // No HTTP/2 trailers: the status is in the body.
            assert!(body.trailers().await.unwrap().is_none_or(|t| t.is_empty()));
            let web = parse_web(&bytes, text);
            assert_eq!(web.messages, [0, 1]);
            assert_eq!(web.trailer("grpc-status"), Some("0"));
            h2 = h2.ready().await.unwrap();
        }
        server.stop.fire();
    });
}

#[test]
fn an_idle_connection_closes_at_shutdown() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(1, false),
            "",
        ))
        .await;
        assert_eq!(h1.response().await.status, 200);
        server.stop.fire();
        let closed = rt::timeout(Duration::from_secs(5), h1.closed()).await;
        assert_eq!(closed.ok(), Some(true));
    });
}

/// A self-signed certificate for `localhost`, made at test time.
fn pki() -> (String, String) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    (cert.pem(), signing_key.serialize_pem())
}

#[test]
fn http1_over_tls_by_alpn() {
    use grpc_compio::transport::{Identity, ServerTlsConfig};
    use rustls::pki_types::pem::PemObject;

    rt::test(|| async {
        let (cert, key) = pki();
        let tls = ServerTlsConfig::new().identity(Identity::from_pem(&cert, &key));
        let server = start(
            Server::builder()
                .tls_config(tls)
                .unwrap()
                .accept_http1(true)
                .http_adapter(GrpcWebLayer::new()),
        )
        .await;
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from_pem_slice(cert.as_bytes()).unwrap())
            .unwrap();
        // ring's provider is deprecated in rustls 0.23.48 for lacking
        // post-quantum key exchange; it is what the workspace builds with.
        #[allow(deprecated)]
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        for alpn in [&[b"http/1.1".to_vec()][..], &[]] {
            let mut config = rustls::ClientConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots.clone())
                .with_no_client_auth();
            config.alpn_protocols = alpn.to_vec();
            let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
            let tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let io = connector.connect(name, tcp).await.unwrap();
            let mut h1 = H1::over(io);
            let body = web_body(8, false);
            h1.send(&web_request(
                "/test.Echo/Echo",
                "application/grpc-web",
                &body,
                "",
            ))
            .await;
            assert_eq!(parse_web(&h1.response().await.body, false).messages, [8]);
        }
        server.stop.fire();
    });
}
