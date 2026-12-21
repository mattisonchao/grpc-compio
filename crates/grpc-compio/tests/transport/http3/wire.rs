//! On the wire: stream resets then GOAWAY on close, graceful stops, and key logs.

use super::*;

/// What a raw h3 server saw of a client's call and connection.
#[derive(Default)]
struct Wire {
    /// How the call's request stream ended.
    stream: Option<String>,
    /// How the connection ended.
    connection: Option<String>,
}

/// An h3 server that answers one call's headers and then records how its
/// request stream and the connection end.
async fn h3_observer(pki: &certs::Pki) -> (SocketAddr, Rc<RefCell<Wire>>) {
    let quic = compio::quic::ServerBuilder::new_with_rustls_server_config(pki.rustls_server())
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let addr = quic.local_addr().unwrap();
    let wire = Rc::new(RefCell::new(Wire::default()));
    let seen = wire.clone();
    rt::spawn(async move {
        let incoming = quic.wait_incoming().await.unwrap();
        let connection = incoming.await.unwrap();
        let mut h3 = compio::quic::h3::server::Connection::<_, Bytes>::new(connection)
            .await
            .unwrap();
        let ended = loop {
            match h3.accept().await {
                Ok(Some(resolver)) => {
                    let (_, mut stream) = resolver.resolve_request().await.unwrap();
                    let head = http::Response::builder()
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    stream.send_response(head).await.unwrap();
                    let seen = seen.clone();
                    rt::spawn(async move {
                        let ended = loop {
                            match stream.recv_data().await {
                                Ok(Some(_)) => continue,
                                Ok(None) => break "end".to_owned(),
                                Err(compio::quic::h3::error::StreamError::RemoteTerminate {
                                    code,
                                }) => break format!("reset {code:?}"),
                                Err(e) => break format!("error {e}"),
                            }
                        };
                        seen.borrow_mut().stream = Some(ended);
                    })
                    .detach();
                }
                // The client's GOAWAY, once its calls have ended.
                Ok(None) => break "goaway".to_owned(),
                Err(e) => break format!("error {e}"),
            }
        };
        seen.borrow_mut().connection = Some(ended);
        drop(quic);
    })
    .detach();
    (addr, wire)
}

/// On the wire, as over HTTP/2: closing resets each open stream with
/// H3_REQUEST_CANCELLED, then sends GOAWAY, so the server sees every call
/// end.
#[test]
fn close_resets_each_stream_then_sends_goaway() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (addr, wire) = h3_observer(&pki).await;
        let channel = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap()
            .connect_lazy();
        let stream: ClientStream = channel
            .call("/test.Svc/Hold", Request::new(()), 1024)
            .await
            .unwrap();
        stream.headers().await.unwrap();
        let reading = rt::spawn(async move { stream.message().await });
        rt::sleep(Duration::from_millis(50)).await;
        channel.close();
        let read = rt::timeout(Duration::from_secs(3), reading)
            .await
            .expect("the read ends promptly")
            .unwrap();
        assert_eq!(read.unwrap_err().code(), Code::Cancelled);
        for _ in 0..300 {
            if wire.borrow().connection.is_some() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let wire = wire.borrow();
        assert_eq!(wire.stream.as_deref(), Some("reset H3_REQUEST_CANCELLED"));
        assert_eq!(wire.connection.as_deref(), Some("goaway"));
    });
}

/// Over HTTP/3: shutting the channel down while a stream is open cancels the
/// server's handler, and its graceful stop finishes promptly.
#[test]
fn shutdown_lets_the_server_stop_gracefully() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        c.inner().shutdown();
        let err = loop {
            match s.message().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("the stream ended without an error"),
                Err(err) => break err,
            }
        };
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        assert!(eventually(&dropped).await, "the server handler is dropped");
        let stopped = rt::timeout(Duration::from_secs(3), server.shutdown()).await;
        assert!(stopped.is_ok(), "the server's graceful stop waited");
        drop(s);
    });
}

/// QUIC uses the same rustls configs, so the key logs cover HTTP/3 too.
#[test]
fn key_logs_cover_http3() {
    rt::test(|| async {
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        let server_log = dir.join(format!("grpc-compio-h3-{pid}-server-keys.log"));
        let client_log = dir.join(format!("grpc-compio-h3-{pid}-client-keys.log"));
        let _ = crate::common::real_fs::remove_file(&server_log);
        let _ = crate::common::real_fs::remove_file(&client_log);
        let pki = certs::Pki::new();
        let server = start_tls(
            Svc::default(),
            Server::builder(),
            pki.server().key_log_path(&server_log),
            pki.client().key_log_path(&client_log),
        )
        .await;
        let c = server.client();
        let resp = c
            .unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 3);
        let secrets = |path: &std::path::Path| {
            let mut lines: Vec<String> = crate::common::real_fs::read_to_string(path)
                .unwrap()
                .lines()
                .filter(|l| l.contains("TRAFFIC_SECRET_0 "))
                .map(str::to_owned)
                .collect();
            lines.sort();
            lines
        };
        let client = secrets(&client_log);
        assert_eq!(client.len(), 2, "{client:?}");
        assert_eq!(secrets(&server_log), client);
        c.inner().close();
        server.shutdown().await;
        let _ = crate::common::real_fs::remove_file(&server_log);
        let _ = crate::common::real_fs::remove_file(&client_log);
    });
}

/// A server that closes the connection with H3_NO_ERROR under a running
/// call, with no GOAWAY first: the call fails UNAVAILABLE, and the client
/// takes the close as a quiet one (#185).
#[test]
fn a_connection_closed_with_h3_no_error_fails_its_call() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let quic = compio::quic::ServerBuilder::new_with_rustls_server_config(pki.rustls_server())
            .bind("127.0.0.1:0")
            .await
            .unwrap();
        let addr = quic.local_addr().unwrap();
        rt::spawn(async move {
            let incoming = quic.wait_incoming().await.unwrap();
            let connection = incoming.await.unwrap();
            let raw = connection.clone();
            let mut h3 = compio::quic::h3::server::Connection::<_, Bytes>::new(connection)
                .await
                .unwrap();
            if let Ok(Some(resolver)) = h3.accept().await {
                let (_, mut stream) = resolver.resolve_request().await.unwrap();
                let head = http::Response::builder()
                    .header("content-type", "application/grpc")
                    .body(())
                    .unwrap();
                stream.send_response(head).await.unwrap();
                raw.close(compio::quic::VarInt::from_u32(0x100), b"");
                // Keeps the endpoint until the close is out.
                rt::sleep(Duration::from_millis(200)).await;
            }
            drop(quic);
        })
        .detach();
        let channel = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap()
            .connect_lazy();
        let stream: ClientStream = channel
            .call("/test.Svc/Hold", Request::new(()), 1024)
            .await
            .unwrap();
        // The close may come before the headers do.
        let failed = async {
            stream.headers().await?;
            stream.message().await.map(drop)
        };
        let failed = rt::timeout(Duration::from_secs(3), failed)
            .await
            .expect("the call ends promptly");
        assert_eq!(failed.unwrap_err().code(), Code::Unavailable);
        channel.close();
    });
}
