use super::*;

use crate::transport::{Certificate, ClientTlsConfig};

/// The first datagram a dial to `steer` sends, read by a plain UDP socket
/// standing in for the server (it never answers, so the dial times out).
fn first_initial(steer: Option<SlotId>) -> Vec<u8> {
    let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let reader = std::thread::spawn(move || {
        let mut buf = vec![0u8; 2048];
        let (n, _) = server.recv_from(&mut buf).expect("the client's Initial");
        buf.truncate(n);
        buf
    });
    let rcgen::CertifiedKey { cert, .. } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(true)
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem())))
        .unwrap();
    rt::block_on(async {
        let addrs = [addr];
        let dial = connect(&endpoint, &addrs, None, steer);
        let _ = rt::timeout(Duration::from_millis(300), dial).await;
    });
    reader.join().unwrap()
}

#[test]
fn a_steered_dial_names_its_slot_in_the_first_initial() {
    for slot in [0, 2, 513] {
        let datagram = first_initial(Some(SlotId::new(slot)));
        assert_eq!(cid::select(&datagram), slot, "{:02x?}", &datagram[..16]);
    }
}

#[test]
fn an_unsteered_dial_names_no_slot() {
    let datagram = first_initial(None);
    // quinn picks a random 20-byte ID: not our length, so no slot.
    assert_ne!(datagram[5] as usize, cid::CID_LEN);
    assert_eq!(cid::select(&datagram), cid::NO_SLOT);
}

#[test]
fn slots_past_the_layout_are_not_steered() {
    let datagram = first_initial(Some(SlotId::new(70_000)));
    assert_eq!(cid::select(&datagram), cid::NO_SLOT);
}

// --- Calls against a raw h3 server ------------------------------------------

use crate::transport::transport_tests::{RUNTIME_EVENTS, capture, logged};

/// A self-signed certificate for `localhost`, and its key, in PEM.
fn pki() -> (String, String) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    (cert.pem(), signing_key.serialize_pem())
}

/// A raw h3 server with `pem`'s certificate. Each request does what its
/// path says:
///
/// - `/reset/<code>`: resets the response with H3 code `<code>` (in hex);
/// - `/data/<n>`: answers with a head, `n` bytes and OK trailers;
/// - `/head-then-reset`: answers with a head, then resets with
///   H3_INTERNAL_ERROR once the request ends;
/// - `/stop-sending`: answers with a head, stops the request with
///   H3_REQUEST_CANCELLED, and holds the stream;
/// - `/hold`: answers with a head and holds the stream without reading;
/// - `/close`: closes the connection with error code 0x101.
async fn raw_server(pem: &(String, String)) -> SocketAddr {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let cert = CertificateDer::from_pem_slice(pem.0.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(pem.1.as_bytes()).unwrap();
    let mut tls = rustls::ServerConfig::builder_with_provider(crate::transport::tls::provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let quic = compio::quic::ServerBuilder::new_with_rustls_server_config(tls)
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let addr = quic.local_addr().unwrap();
    rt::spawn(async move {
        while let Some(incoming) = quic.wait_incoming().await {
            let Ok(connection) = incoming.await else {
                continue;
            };
            rt::spawn(serve_raw(connection)).detach();
        }
    })
    .detach();
    addr
}

async fn serve_raw(connection: compio::quic::Connection) {
    let Ok(mut h3) =
        compio::quic::h3::server::Connection::<_, Bytes>::new(connection.clone()).await
    else {
        return;
    };
    while let Ok(Some(resolver)) = h3.accept().await {
        let Ok((request, mut stream)) = resolver.resolve_request().await else {
            continue;
        };
        let path = request.uri().path().to_owned();
        if path == "/close" {
            connection.close(VarInt::from_u32(0x101), b"bye");
            return;
        }
        rt::spawn(async move {
            let head = http::Response::builder()
                .header("content-type", "application/grpc")
                .body(())
                .unwrap();
            if let Some(code) = path.strip_prefix("/reset/") {
                let code = u64::from_str_radix(code, 16).unwrap();
                let code = [
                    H3Code::H3_REQUEST_CANCELLED,
                    H3Code::H3_REQUEST_REJECTED,
                    H3Code::H3_EXCESSIVE_LOAD,
                    H3Code::H3_INTERNAL_ERROR,
                ]
                .into_iter()
                .find(|c| c.value() == code)
                .unwrap();
                stream.stop_stream(code);
                stream.stop_sending(code);
                return;
            }
            stream.send_response(head).await.unwrap();
            let mut ok = HeaderMap::new();
            ok.insert("grpc-status", "0".parse().unwrap());
            match path.as_str() {
                "/head-then-reset" => {
                    let _ = stream.recv_data().await;
                    stream.stop_stream(H3Code::H3_INTERNAL_ERROR);
                    return;
                }
                "/stop-sending" => stream.stop_sending(H3Code::H3_REQUEST_CANCELLED),
                "/hold" => {}
                data => {
                    let n: usize = data.strip_prefix("/data/").unwrap().parse().unwrap();
                    let mut sent = 0;
                    while sent < n {
                        let piece = (n - sent).min(16 * 1024);
                        if stream.send_data(Bytes::from(vec![7; piece])).await.is_err() {
                            return;
                        }
                        sent += piece;
                    }
                    let _ = stream.send_trailers(ok).await;
                    return;
                }
            }
            // Held until the client goes.
            let _ = stream.recv_data().await;
            std::future::pending::<()>().await;
        })
        .detach();
    }
}

fn endpoint_to(addr: SocketAddr, pem: &(String, String)) -> Endpoint {
    Endpoint::from_shared(format!("https://localhost:{}", addr.port()))
        .unwrap()
        .http3(true)
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&pem.0)))
        .unwrap()
}

async fn dial(endpoint: &Endpoint, addr: SocketAddr) -> Rc<dyn ClientTransport> {
    match connect(endpoint, &[addr], None, None).await {
        Ok(transport) => transport,
        Err(status) => panic!("no connection: {status:?}"),
    }
}

fn request_to(path: &str) -> Request<()> {
    Request::builder()
        .method("POST")
        .uri(format!("https://localhost{path}"))
        .header("content-type", "application/grpc")
        .body(())
        .unwrap()
}

async fn open(transport: &Rc<dyn ClientTransport>, path: &str) -> Box<dyn CallStream> {
    match transport.clone().open(request_to(path)).await {
        Ok(call) => call,
        Err(status) => panic!("the call didn't open: {status:?}"),
    }
}

/// Dials that can't start fail at once, saying why: no TLS config, a TLS
/// config QUIC can't use (no Initial cipher suite), and an address no one can be at.
#[test]
fn dials_that_cannot_start_say_why() {
    rt::test(|| async {
        let plain = Endpoint::from_static("http://localhost:1");
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let err = connect(&plain, &[addr], None, None).await.err().unwrap();
        assert!(err.message().contains("needs a TLS config"), "{err:?}");

        // Without TLS_AES_128_GCM_SHA256, QUIC can't protect its Initials.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::CryptoProvider {
            cipher_suites: vec![rustls::crypto::ring::cipher_suite::TLS13_AES_256_GCM_SHA384],
            ..rustls::crypto::ring::default_provider()
        });
        let no_initial = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        let old = Endpoint::from_static("https://localhost:1")
            .tls_config(ClientTlsConfig::from_rustls(Arc::new(no_initial)))
            .unwrap();
        let err = connect(&old, &[addr], None, None).await.err().unwrap();
        assert!(
            err.message().contains("HTTP/3 TLS configuration"),
            "{err:?}"
        );

        let pem = pki();
        let port_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let err = connect(&endpoint_to(port_zero, &pem), &[port_zero], None, None)
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("dial"), "{err:?}");
    });
}

/// A dial to an IPv6 address starts from an IPv6 socket. Nobody answers
/// here: it is cut short.
#[test]
fn an_ipv6_dial_binds_an_ipv6_socket() {
    rt::test(|| async {
        let pem = pki();
        let addr: SocketAddr = "[::1]:9".parse().unwrap();
        let endpoint = endpoint_to(addr, &pem);
        let addrs = [addr];
        let dial = connect(&endpoint, &addrs, None, None);
        let _ = rt::timeout(Duration::from_millis(100), dial).await;
    });
}

/// A RESET_STREAM's code gives the call's status code, as gRPC maps it.
#[test]
fn reset_codes_map_to_status_codes() {
    rt::test(|| async {
        let pem = pki();
        let addr = raw_server(&pem).await;
        let transport = dial(&endpoint_to(addr, &pem), addr).await;
        let cases = [
            (H3Code::H3_REQUEST_CANCELLED, false, Code::Cancelled),
            (H3Code::H3_REQUEST_CANCELLED, true, Code::DeadlineExceeded),
            (H3Code::H3_REQUEST_REJECTED, false, Code::Unavailable),
            (H3Code::H3_EXCESSIVE_LOAD, false, Code::ResourceExhausted),
            (H3Code::H3_INTERNAL_ERROR, false, Code::Internal),
        ];
        for (reset, expired, want) in cases {
            let mut call = open(&transport, &format!("/reset/{:x}", reset.value())).await;
            call.close_send();
            let head = poll_fn(|cx| call.poll_head(cx, expired)).await;
            let status = head.err().unwrap();
            assert_eq!(status.code(), want, "{reset:?}: {status:?}");
            assert!(status.message().contains("RESET_STREAM"), "{status:?}");
            // The head is gone.
            let again = poll_fn(|cx| call.poll_head(cx, false)).await;
            assert_eq!(again.err().map(|s| s.code()), Some(Code::Cancelled));
        }
        transport.close();
    });
}

/// A reset after the head fails the read with the reset's status, and
/// leaves no trailers.
#[test]
fn a_reset_after_the_head_fails_the_read() {
    rt::test(|| async {
        let pem = pki();
        let addr = raw_server(&pem).await;
        let transport = dial(&endpoint_to(addr, &pem), addr).await;
        let mut call = open(&transport, "/head-then-reset").await;
        // Before the head: nothing to read.
        assert!(matches!(
            poll_fn(|cx| Poll::Ready(call.poll_data(cx, false))).await,
            Poll::Ready(None)
        ));
        assert!(matches!(
            poll_fn(|cx| Poll::Ready(call.poll_trailers(cx))).await,
            Poll::Ready(None)
        ));
        poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
        call.close_send();
        let data = poll_fn(|cx| call.poll_data(cx, false)).await;
        let status = data.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::Internal, "{status:?}");
        assert_eq!(poll_fn(|cx| call.poll_trailers(cx)).await, None);
        transport.close();
    });
}

/// A call holds at most its window of unreleased response bytes: the read
/// waits past it, and a release wakes it.
#[test]
fn reads_wait_for_releases_past_the_window() {
    rt::test(|| async {
        let pem = pki();
        let addr = raw_server(&pem).await;
        let endpoint = endpoint_to(addr, &pem).initial_stream_window_size(65_535);
        let transport = dial(&endpoint, addr).await;
        let mut call = open(&transport, "/data/200000").await;
        call.close_send();
        poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
        let mut held = 0;
        let waited = loop {
            let next = rt::timeout(
                Duration::from_millis(200),
                poll_fn(|cx| call.poll_data(cx, false)),
            )
            .await;
            match next {
                Ok(Some(data)) => held += data.unwrap().len(),
                Ok(None) => panic!("the response ended unreleased"),
                Err(_) => break held,
            }
        };
        assert!(waited >= 65_535, "{waited}");
        let mut cx = std::task::Context::from_waker(Waker::noop());
        assert!(call.poll_data(&mut cx, false).is_pending());
        call.release_capacity(held);
        let mut total = held;
        while let Some(data) = poll_fn(|cx| call.poll_data(cx, false)).await {
            let n = data.unwrap().len();
            call.release_capacity(n);
            total += n;
        }
        assert_eq!(total, 200_000);
        transport.close();
    });
}

/// A request the server stopped can't send: the failed send ends the
/// sending side, and later sends, finishes and capacity waits fail or do
/// nothing.
#[test]
fn a_stopped_request_cannot_send() {
    rt::test(|| async {
        let pem = pki();
        let addr = raw_server(&pem).await;
        let transport = dial(&endpoint_to(addr, &pem), addr).await;
        let mut call = open(&transport, "/stop-sending").await;
        poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
        // Sends queue behind each other; the stop fails one, and the
        // ones behind it with it.
        let mut failed = false;
        for _ in 0..1000 {
            if call.send_data(Chunk::end()).is_err() {
                failed = true;
                break;
            }
            call.send_data(Chunk::end()).unwrap();
            if poll_fn(|cx| call.poll_capacity(cx, 1)).await.is_err() {
                failed = true;
                break;
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        assert!(failed, "the stop never reached the client");
        assert!(poll_fn(|cx| call.poll_capacity(cx, 1)).await.is_err());
        assert!(call.send_data(Chunk::end()).is_err());
        call.close_send();
        call.close_send();
        transport.close();
    });
}

/// A reset while a send is in flight stops it with the reset's code; a
/// second reset, or one after the request finished, does nothing more.
#[test]
fn a_reset_stops_the_send_in_flight() {
    rt::test(|| async {
        let pem = pki();
        let addr = raw_server(&pem).await;
        let transport = dial(&endpoint_to(addr, &pem), addr).await;
        let mut call = open(&transport, "/hold").await;
        poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
        // More than the server's window: the send waits in flight.
        call.send_data(Chunk::raw(Bytes::from(vec![1; 4 * 1024 * 1024])))
            .unwrap();
        let mut cx = std::task::Context::from_waker(Waker::noop());
        assert!(call.poll_capacity(&mut cx, 1).is_pending());
        assert!(call.closed().is_none());
        call.reset(Reset::ProtocolError);
        call.reset(Reset::Cancel);
        assert!(poll_fn(|cx| call.poll_capacity(cx, 1)).await.is_err());

        let mut done = open(&transport, "/hold").await;
        done.close_send();
        poll_fn(|cx| done.poll_head(cx, false)).await.unwrap();
        done.reset(Reset::NoError);
        transport.close();
    });
}

/// A closed connection takes no calls, and its calls end at their next
/// step; closing again does nothing.
#[test]
fn a_closed_connection_ends_its_calls() {
    rt::test(|| async {
        let pem = pki();
        let addr = raw_server(&pem).await;
        let transport = dial(&endpoint_to(addr, &pem), addr).await;
        let mut call = open(&transport, "/hold").await;
        poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
        transport.close();
        transport.close();
        assert!(call.closed().is_some());
        assert!(poll_fn(|cx| call.poll_capacity(cx, 1)).await.is_err());
        assert_eq!(poll_fn(|cx| call.poll_trailers(cx)).await, None);
        let again = transport.clone().open(request_to("/hold")).await;
        assert_eq!(again.err().map(|s| s.code()), Some(Code::Cancelled));
    });
}

/// A server that closes the connection with an error ends it, and the
/// connection's task says why.
#[test]
fn a_connection_the_server_closes_with_an_error_ends() {
    let ((), events) = capture(|| {
        rt::test(|| async {
            let pem = pki();
            let addr = raw_server(&pem).await;
            let transport = dial(&endpoint_to(addr, &pem), addr).await;
            let mut call = open(&transport, "/close").await;
            call.close_send();
            let head = poll_fn(|cx| call.poll_head(cx, false)).await;
            assert_eq!(head.err().map(|s| s.code()), Some(Code::Unavailable));
            rt::timeout(
                Duration::from_secs(10),
                poll_fn(|cx| transport.poll_ended(cx)),
            )
            .await
            .expect("the connection ends");
        });
    });
    assert!(
        !RUNTIME_EVENTS || logged(&events, &["HTTP/3 client connection failed"]),
        "{events:?}"
    );
}

#[test]
fn the_default_keep_alive_keeps_a_connection_inside_its_idle_timeout() {
    let secs = Duration::from_secs;
    assert_eq!(default_keep_alive(Some(secs(30))), secs(15));
    assert_eq!(
        default_keep_alive(Some(secs(10))),
        secs(5),
        "half the timeout"
    );
    assert_eq!(default_keep_alive(Some(secs(600))), secs(15));
    assert_eq!(default_keep_alive(None), secs(15), "no timeout");
    assert_eq!(
        default_keep_alive(Some(Duration::ZERO)),
        secs(15),
        "zero is none"
    );
    assert_eq!(
        default_keep_alive(Some(Duration::from_micros(1))),
        Duration::from_millis(1),
        "never a busy loop"
    );
}
