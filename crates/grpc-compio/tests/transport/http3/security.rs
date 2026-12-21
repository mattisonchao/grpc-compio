//! Availability and security: no server, untrusted servers, servers without TLS, mutual TLS, on_end, UDP endpoints and vanished clients.

use super::*;

#[test]
fn no_server_is_unavailable() {
    rt::test(|| async {
        let client_tls = certs::Pki::new().client();
        // A port nothing is bound to.
        let port = std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let endpoint = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
            .unwrap()
            .http3(true)
            .tls_config(client_tls)
            .unwrap()
            .connect_timeout(Duration::from_millis(500));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn untrusted_server_is_unavailable() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        // A client that trusts another certificate.
        let other = certs::Pki::new().client();
        let endpoint = server
            .endpoint()
            .tls_config(other)
            .unwrap()
            .connect_timeout(Duration::from_secs(5));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn a_server_without_tls_is_refused() {
    rt::test(|| async {
        let mut server = Server::builder();
        let router = server.add_service(Svc::default());
        let served = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            router
                .serve_http3_with_socket(socket, std::future::ready(()))
                .await
        };
        let err = served.unwrap_err();
        assert!(matches!(err, Error::Tls(_)), "{err:?}");
    });
}

#[test]
fn mutual_tls_gives_the_handler_the_peer_certs() {
    rt::test(|| async {
        let server_pki = certs::Pki::new();
        let client_pki = certs::Pki::new();
        let server_tls = server_pki
            .server()
            .client_ca_root(Certificate::from_pem(&client_pki.cert));
        let client_tls = server_pki
            .client()
            .identity(Identity::from_pem(&client_pki.cert, &client_pki.key));
        let server = start_tls(Svc::default(), Server::builder(), server_tls, client_tls).await;
        let c = server.client();
        let resp = c
            .unary(Request::new(num(0)), "/test.Svc/Peers", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 1);
        // Without a client certificate, the handshake fails.
        let endpoint = server
            .endpoint()
            .tls_config(server_pki.client())
            .unwrap()
            .connect_timeout(Duration::from_secs(5));
        let anonymous = Client::new(endpoint.connect_lazy());
        let err = anonymous
            .unary(Request::new(num(0)), "/test.Svc/Peers", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        c.inner().close();
        server.shutdown().await;
    });
}

/// Records how its call ended.
struct Ended(Rc<RefCell<Vec<Code>>>);

impl CallHook for Ended {
    fn on_end(&self, status: &mut Status) {
        self.0.borrow_mut().push(status.code());
    }
}

#[test]
fn on_end_sees_how_each_call_ended() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let channel = server.endpoint().connect_lazy();
        let ended = Rc::new(RefCell::new(Vec::new()));
        let record = |stream: &ClientStream| stream.hook(Ended(ended.clone()));
        let encoded = |n| Bytes::from(prost::Message::encode_to_vec(&num(n)));

        let echo = channel
            .call("/test.Svc/Echo", Request::new(()), usize::MAX)
            .await
            .unwrap();
        record(&echo);
        echo.send_message(encoded(3)).await.unwrap();
        echo.close_send();
        while echo.message().await.unwrap().is_some() {}

        let fail = channel
            .call("/test.Svc/Fail", Request::new(()), usize::MAX)
            .await
            .unwrap();
        record(&fail);
        fail.send_message(encoded(1)).await.unwrap();
        fail.close_send();
        assert!(fail.message().await.is_err());

        let forever = channel
            .call("/test.Svc/Forever", Request::new(()), usize::MAX)
            .await
            .unwrap();
        record(&forever);
        forever.send_message(encoded(0)).await.unwrap();
        forever.close_send();
        assert!(forever.message().await.unwrap().is_some());
        drop(forever);

        assert_eq!(
            *ended.borrow(),
            [Code::Ok, Code::InvalidArgument, Code::Cancelled]
        );
        channel.close();
        server.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn http3_needs_a_udp_endpoint() {
    rt::test(|| async {
        let endpoint = Endpoint::from_static("unix:/nonexistent/grpc.sock").http3(true);
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(
            err.message().contains("HTTP/3 runs over UDP only"),
            "{err:?}"
        );
    });
}

/// A graceful shutdown finishes once the calls in flight have ended, even
/// when a client went away without closing its connection: the server
/// doesn't wait out QUIC's idle timeout for it.
#[test]
fn shutdown_does_not_wait_for_a_vanished_client() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = server.endpoint();
        // The client runs on a runtime of its own, which ends without
        // closing its QUIC connection.
        let client = std::thread::spawn(move || {
            rt::block_on(async move {
                let c = Client::new(endpoint.connect_lazy());
                c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap();
            });
        });
        // Wait without blocking this core: it serves the call.
        while !client.is_finished() {
            rt::sleep(Duration::from_millis(5)).await;
        }
        client.join().unwrap();
        let shutdown = rt::timeout(Duration::from_secs(5), server.shutdown()).await;
        assert!(
            shutdown.is_ok(),
            "the shutdown waited for the vanished client"
        );
    });
}
