//! `HttpServer` on the wire: paths, bodies, keep-alive and its idle limit,
//! clients that read slowly or go away, shutdown, panics, settings that
//! can't be used, and TLS. On compio.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use grpc_compio::rt;
use grpc_compio::server::{
    HandlerPanics, HttpBody, HttpRequestExt, HttpServer, Listener, ListenerOptions,
};
use grpc_compio::transport::Error;
use http::{Method, Request, Response, StatusCode};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::common::Trigger;

const SOON: Duration = Duration::from_secs(10);

/// An `HttpServer` serving on a free port.
pub(super) struct Running {
    pub(super) addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    /// Shuts the server down and waits for it.
    pub(super) async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

/// Starts `server` on a free port.
pub(super) async fn start(server: HttpServer) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let serving = rt::spawn(
        server
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        stop,
        serving,
    }
}

/// A response as read off the wire.
#[derive(Debug)]
pub(super) struct Answer {
    pub(super) head: String,
    pub(super) body: Vec<u8>,
}

impl Answer {
    pub(super) fn status(&self) -> u16 {
        self.head[9..12].parse().unwrap()
    }

    /// The value of header `name`, if it has one.
    pub(super) fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }

    pub(super) fn text(&self) -> &str {
        std::str::from_utf8(&self.body).unwrap()
    }
}

/// Reads one response whose body has a length (or none, for `head_only`);
/// `None` if the connection closed first.
pub(super) async fn read_answer<I: AsyncRead + Unpin>(
    io: &mut I,
    head_only: bool,
) -> Option<Answer> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8];
        match io.read(&mut byte).await {
            Ok(1) => head.push(byte[0]),
            _ => return None,
        }
    }
    let mut answer = Answer {
        head: String::from_utf8(head).unwrap(),
        body: Vec::new(),
    };
    let len: usize = match answer.header("content-length") {
        Some(len) if !head_only => len.parse().unwrap(),
        _ => 0,
    };
    answer.body = vec![0; len];
    io.read_exact(&mut answer.body).await.ok()?;
    Some(answer)
}

/// Writes `request` and flushes it.
pub(super) async fn send<I: AsyncWrite + Unpin>(io: &mut I, request: &[u8]) {
    io.write_all(request).await.unwrap();
    io.flush().await.unwrap();
}

/// One request on a new connection, and its answer.
pub(super) async fn exchange(addr: SocketAddr, request: &str) -> Answer {
    let mut tcp = rt::TcpStream::connect(addr).await.unwrap();
    send(&mut tcp, request.as_bytes()).await;
    let head_only = request.starts_with("HEAD ");
    rt::timeout(SOON, read_answer(&mut tcp, head_only))
        .await
        .expect("an answer in time")
        .expect("an answer")
}

/// `GET path`, closing the connection after it.
pub(super) fn get(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n")
}

/// Waits until the client's side sees the connection closed: `true` if it
/// was within `within`.
async fn closes_within<I: AsyncRead + Unpin>(io: &mut I, within: Duration) -> bool {
    let mut rest = Vec::new();
    matches!(
        rt::timeout(within, io.read_to_end(&mut rest)).await,
        Ok(Ok(_))
    )
}

/// An answer with `code` and `body`.
fn answer(code: StatusCode, body: impl Into<HttpBody>) -> Response<HttpBody> {
    let mut answer = Response::new(body.into());
    *answer.status_mut() = code;
    answer
}

/// Says the path it got; GET and HEAD only.
async fn echo_path(request: Request<HttpBody>) -> Response<HttpBody> {
    if request.method() != Method::GET && request.method() != Method::HEAD {
        return answer(StatusCode::METHOD_NOT_ALLOWED, HttpBody::empty());
    }
    answer(StatusCode::OK, request.uri().path().to_owned())
}

/// Says its name and the path it got.
fn named(name: &'static str) -> impl AsyncFn(Request<HttpBody>) -> Response<HttpBody> + 'static {
    async move |request: Request<HttpBody>| {
        answer(StatusCode::OK, format!("{name} {}", request.uri().path()))
    }
}

/// Answers with the request body, if it is at most 16 bytes; 413 if not.
async fn echo_body(request: Request<HttpBody>) -> Response<HttpBody> {
    match request.into_body().collect(16).await {
        Ok(body) => answer(StatusCode::OK, body),
        Err(_) => answer(StatusCode::PAYLOAD_TOO_LARGE, HttpBody::empty()),
    }
}

#[test]
fn exact_paths_prefixes_and_404() {
    rt::test(|| async {
        let server = start(
            HttpServer::builder()
                .add_service("/metrics", named("metrics"))
                .add_service("/shards/", named("shards"))
                .add_service("/shards/admin/", named("admin")),
        )
        .await;
        let cases = [
            ("/metrics", 200, "metrics /metrics"),
            ("/metrics?x=1", 200, "metrics /metrics"),
            ("/shards/7", 200, "shards /shards/7"),
            ("/shards/admin/users", 200, "admin /shards/admin/users"),
            ("/metrics/x", 404, ""),
            ("/shards", 404, ""),
            ("/", 404, ""),
        ];
        for (path, status, text) in cases {
            let answer = exchange(server.addr, &get(path)).await;
            assert_eq!(answer.status(), status, "{path}: {answer:?}");
            assert_eq!(answer.text(), text, "{path}");
        }
        server.shutdown().await;
    });
}

#[test]
fn a_service_decides_on_methods_and_head_gets_the_head_alone() {
    rt::test(|| async {
        let server = start(HttpServer::builder().add_service("/page", echo_path)).await;
        let post =
            "POST /page HTTP/1.1\r\nhost: t\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        assert_eq!(exchange(server.addr, post).await.status(), 405);
        let head = exchange(
            server.addr,
            "HEAD /page HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(head.status(), 200, "{head:?}");
        assert_eq!(head.header("content-length"), Some("5"), "{head:?}");
        assert!(head.body.is_empty());
        server.shutdown().await;
    });
}

#[test]
fn a_post_body_and_one_over_the_limit() {
    rt::test(|| async {
        let server = start(HttpServer::builder().add_service("/echo", echo_body)).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            b"POST /echo HTTP/1.1\r\nhost: t\r\ncontent-length: 5\r\n\r\nhello",
        )
        .await;
        let echoed = read_answer(&mut tcp, false).await.unwrap();
        assert_eq!((echoed.status(), echoed.text()), (200, "hello"));
        // Over the limit by its length: refused unread, and the body read
        // past, so the connection serves on.
        let over = format!(
            "POST /echo HTTP/1.1\r\nhost: t\r\ncontent-length: 32\r\n\r\n{}",
            "x".repeat(32)
        );
        send(&mut tcp, over.as_bytes()).await;
        assert_eq!(read_answer(&mut tcp, false).await.unwrap().status(), 413);
        // Chunked, over the limit as it comes.
        let chunked = format!(
            "POST /echo HTTP/1.1\r\nhost: t\r\ntransfer-encoding: chunked\r\n\r\n10\r\n{}\r\n10\r\n{}\r\n0\r\n\r\n",
            "a".repeat(16),
            "b".repeat(16),
        );
        send(&mut tcp, chunked.as_bytes()).await;
        assert_eq!(read_answer(&mut tcp, false).await.unwrap().status(), 413);
        send(&mut tcp, get("/echo").as_bytes()).await;
        let last = read_answer(&mut tcp, false).await.unwrap();
        assert_eq!((last.status(), last.text()), (200, ""));
        server.shutdown().await;
    });
}

/// A body past the window that nobody reads closes the connection once
/// the answer is out.
#[test]
fn an_unread_body_past_the_window_closes_the_connection() {
    rt::test(|| async {
        let server = start(HttpServer::builder().add_service("/echo", echo_body)).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let len = 4 << 20;
        send(
            &mut tcp,
            format!("POST /echo HTTP/1.1\r\nhost: t\r\ncontent-length: {len}\r\n\r\n").as_bytes(),
        )
        .await;
        assert_eq!(read_answer(&mut tcp, false).await.unwrap().status(), 413);
        // Writes fail or stall once the server stops reading.
        let chunk = vec![b'x'; 64 * 1024];
        let _ = rt::timeout(SOON, async {
            for _ in 0..(len / chunk.len()) {
                if tcp.write_all(&chunk).await.is_err() {
                    break;
                }
            }
        })
        .await;
        assert!(closes_within(&mut tcp, SOON).await);
        server.shutdown().await;
    });
}

#[test]
fn keep_alive_serves_requests_in_turn() {
    rt::test(|| async {
        let server = start(
            HttpServer::builder()
                .add_service("/", echo_path)
                .add_service("/a/", echo_path),
        )
        .await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        for path in ["/", "/a/1", "/a/2"] {
            send(
                &mut tcp,
                format!("GET {path} HTTP/1.1\r\nhost: t\r\n\r\n").as_bytes(),
            )
            .await;
            let answer = read_answer(&mut tcp, false).await.unwrap();
            assert_eq!((answer.status(), answer.text()), (200, path));
        }
        // Two at once: answered in order.
        send(
            &mut tcp,
            b"GET /a/x HTTP/1.1\r\nhost: t\r\n\r\nGET /a/y HTTP/1.1\r\nhost: t\r\n\r\n",
        )
        .await;
        assert_eq!(read_answer(&mut tcp, false).await.unwrap().text(), "/a/x");
        assert_eq!(read_answer(&mut tcp, false).await.unwrap().text(), "/a/y");
        server.shutdown().await;
    });
}

/// The handshake timeout bounds the wait for a first request and the idle
/// time between requests.
#[test]
fn an_idle_connection_closes_after_the_handshake_timeout() {
    rt::test(|| async {
        let idle = Duration::from_millis(300);
        let server = start(
            HttpServer::builder()
                .handshake_timeout(idle)
                .add_service("/", echo_path),
        )
        .await;
        let mut silent = rt::TcpStream::connect(server.addr).await.unwrap();
        let mut served = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut served, b"GET / HTTP/1.1\r\nhost: t\r\n\r\n").await;
        assert_eq!(read_answer(&mut served, false).await.unwrap().status(), 200);
        let started = rt::now();
        assert!(closes_within(&mut silent, SOON).await);
        assert!(closes_within(&mut served, SOON).await);
        assert!(started.elapsed() >= idle / 2, "{:?}", started.elapsed());
        server.shutdown().await;
    });
}

#[test]
fn a_slow_reader_gets_all_of_a_large_body() {
    rt::test(|| async {
        let large = async |_: Request<HttpBody>| answer(StatusCode::OK, vec![7u8; 8 << 20]);
        let server = start(HttpServer::builder().add_service("/large", large)).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, get("/large").as_bytes()).await;
        rt::sleep(Duration::from_millis(300)).await;
        let answer = read_answer(&mut tcp, false).await.unwrap();
        assert_eq!(answer.body.len(), 8 << 20);
        assert!(answer.body.iter().all(|byte| *byte == 7));
        server.shutdown().await;
    });
}

/// Notes when it was dropped.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Waits until `flag` is set, for at most [`SOON`].
pub(super) async fn until_set(flag: &AtomicBool) {
    let set = async {
        while !flag.load(Ordering::SeqCst) {
            rt::sleep(Duration::from_millis(1)).await;
        }
    };
    rt::timeout(SOON, set).await.expect("set in time");
}

#[test]
fn a_client_that_goes_away_drops_the_service() {
    rt::test(|| async {
        let (started, dropped) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let (s, d) = (started.clone(), dropped.clone());
        let forever = async move |_: Request<HttpBody>| {
            let _dropped = Dropped(d.clone());
            s.store(true, Ordering::SeqCst);
            std::future::pending::<Response<HttpBody>>().await
        };
        let server = start(HttpServer::builder().add_service("/wait", forever)).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, get("/wait").as_bytes()).await;
        until_set(&started).await;
        drop(tcp);
        until_set(&dropped).await;
        server.shutdown().await;
    });
}

#[test]
fn shutdown_lets_a_running_request_finish() {
    rt::test(|| async {
        let started = Arc::new(AtomicBool::new(false));
        let s = started.clone();
        let slow = async move |_: Request<HttpBody>| {
            s.store(true, Ordering::SeqCst);
            rt::sleep(Duration::from_millis(200)).await;
            answer(StatusCode::OK, "done")
        };
        let server = start(HttpServer::builder().add_service("/slow", slow)).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, b"GET /slow HTTP/1.1\r\nhost: t\r\n\r\n").await;
        until_set(&started).await;
        let addr = server.addr;
        server.stop.fire();
        let answer = read_answer(&mut tcp, false).await.unwrap();
        assert_eq!((answer.status(), answer.text()), (200, "done"));
        assert_eq!(answer.header("connection"), Some("close"), "{answer:?}");
        assert!(closes_within(&mut tcp, SOON).await);
        server.serving.await.unwrap().unwrap();
        assert!(rt::TcpStream::connect(addr).await.is_err());
    });
}

#[test]
fn past_the_grace_a_request_still_running_goes_unanswered() {
    rt::test(|| async {
        let started = Arc::new(AtomicBool::new(false));
        let s = started.clone();
        let forever = async move |_: Request<HttpBody>| {
            s.store(true, Ordering::SeqCst);
            std::future::pending::<Response<HttpBody>>().await
        };
        let server = start(
            HttpServer::builder()
                .shutdown_grace(Duration::from_millis(100))
                .add_service("/wait", forever),
        )
        .await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, get("/wait").as_bytes()).await;
        until_set(&started).await;
        server.stop.fire();
        assert!(read_answer(&mut tcp, false).await.is_none());
        rt::timeout(SOON, server.serving)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    });
}

#[test]
fn a_panicking_service_is_answered_500() {
    rt::test(|| async {
        let calls = Rc::new(Cell::new(0));
        let counted = calls.clone();
        let panics = async move |_: Request<HttpBody>| -> Response<HttpBody> {
            counted.set(counted.get() + 1);
            panic!("as the test asks")
        };
        let server = start(HttpServer::builder().add_service("/panic", panics)).await;
        assert_eq!(exchange(server.addr, &get("/panic")).await.status(), 500);
        assert_eq!(exchange(server.addr, &get("/panic")).await.status(), 500);
        assert_eq!(calls.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_panic_propagates_when_asked() {
    rt::test(|| async {
        let panics =
            async |_: Request<HttpBody>| -> Response<HttpBody> { panic!("as the test asks") };
        let server = start(
            HttpServer::builder()
                .handler_panics(HandlerPanics::Propagate)
                .add_service("/panic", panics),
        )
        .await;
        assert_eq!(exchange(server.addr, &get("/panic")).await.status(), 500);
        let ended = rt::timeout(SOON, server.serving).await.unwrap();
        assert!(ended.is_err(), "the serving task panicked");
    });
}

#[test]
fn settings_that_cant_be_used_fail_before_any_port_opens() {
    rt::test(|| async {
        let addr = "127.0.0.1:0".parse().unwrap();
        let twice = HttpServer::builder()
            .listen(addr)
            .add_service("/a", echo_path)
            .add_service("/a", echo_path);
        let relative = HttpServer::builder()
            .listen(addr)
            .add_service("a", echo_path);
        let nowhere = HttpServer::builder().add_service("/a", echo_path);
        for (server, says) in [
            (twice, "has a service already"),
            (relative, "must start with `/`"),
            (nowhere, "HttpServer::listen"),
        ] {
            match server.serve().await {
                Err(Error::Config(message)) => assert!(message.contains(says), "{message}"),
                other => panic!("expected a config error, got {other:?}"),
            }
        }
        let debug = format!("{:?}", HttpServer::builder().add_service("/a/", echo_path));
        assert!(debug.contains(r#"paths: ["/a/"]"#), "{debug}");
    });
}

#[test]
fn max_connections_closes_the_ones_past_it() {
    rt::test(|| async {
        let server = start(
            HttpServer::builder()
                .max_connections(1)
                .add_service("/", echo_path),
        )
        .await;
        let mut first = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut first, b"GET / HTTP/1.1\r\nhost: t\r\n\r\n").await;
        assert_eq!(read_answer(&mut first, false).await.unwrap().status(), 200);
        let mut second = rt::TcpStream::connect(server.addr).await.unwrap();
        assert!(closes_within(&mut second, SOON).await);
        drop(first);
        server.shutdown().await;
    });
}

#[cfg(feature = "tls")]
mod tls {
    use super::*;
    use crate::certs;

    /// A TLS connection offering `alpn`, or the handshake's error.
    async fn connect(
        addr: SocketAddr,
        pki: &certs::Pki,
        alpn: &[&[u8]],
    ) -> std::io::Result<tokio_rustls::client::TlsStream<rt::TcpStream>> {
        let mut config = pki.rustls_client();
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        let tcp = rt::TcpStream::connect(addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await
    }

    /// With a client CA, the certificates the client presented reach the
    /// service, and the connection counts as TLS.
    #[test]
    fn a_service_reads_the_clients_certificates() {
        rt::test(|| async {
            use grpc_compio::transport::Certificate;
            use rustls::pki_types::pem::PemObject;
            use rustls::pki_types::{CertificateDer, PrivateKeyDer};

            let pki = certs::Pki::new();
            let certs = async |request: Request<HttpBody>| {
                let chain = request.peer_certs().map_or(0, |chain| chain.len());
                let level = request.auth_info().map(|auth| auth.security_level());
                answer(StatusCode::OK, format!("{chain} {level:?}"))
            };
            let tls = pki
                .server()
                .client_ca_root(Certificate::from_pem(&pki.cert));
            let server = start(
                HttpServer::builder()
                    .tls_config(tls)
                    .unwrap()
                    .add_service("/certs", certs),
            )
            .await;
            let cert = CertificateDer::from_pem_slice(pki.cert.as_bytes()).unwrap();
            let key = PrivateKeyDer::from_pem_slice(pki.key.as_bytes()).unwrap();
            let mut roots = rustls::RootCertStore::empty();
            roots.add(cert.clone()).unwrap();
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_client_auth_cert(vec![cert], key)
                .unwrap();
            let tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let mut tls = tokio_rustls::TlsConnector::from(Arc::new(config))
                .connect(name, tcp)
                .await
                .unwrap();
            send(&mut tls, get("/certs").as_bytes()).await;
            let answer = read_answer(&mut tls, false).await.unwrap();
            assert_eq!(answer.text(), "1 Some(PrivacyAndIntegrity)");
            server.shutdown().await;
        });
    }

    /// ALPN offers `http/1.1` alone: a client that asks only for `h2` is
    /// refused; one that asks for both, or for nothing, gets HTTP/1.1.
    #[test]
    fn tls_offers_http1_alone() {
        rt::test(|| async {
            let pki = certs::Pki::new();
            let server = start(
                HttpServer::builder()
                    .tls_config(pki.server())
                    .unwrap()
                    .add_service("/", echo_path),
            )
            .await;
            assert!(connect(server.addr, &pki, &[b"h2"]).await.is_err());
            for alpn in [&[b"h2".as_slice(), b"http/1.1"][..], &[]] {
                let mut tls = connect(server.addr, &pki, alpn).await.unwrap();
                let picked = tls.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
                let expected = (!alpn.is_empty()).then(|| b"http/1.1".to_vec());
                assert_eq!(picked, expected);
                send(&mut tls, get("/x").as_bytes()).await;
                let answer = read_answer(&mut tls, false).await.unwrap();
                assert_eq!((answer.status(), answer.text()), (200, "/x"));
            }
            server.shutdown().await;
        });
    }
}

/// Answers with what it knows of the client: its address, the server's,
/// and how the connection is secured.
async fn peer(request: Request<HttpBody>) -> Response<HttpBody> {
    let text = format!(
        "{:?} {:?} {:?}",
        request.remote_addr(),
        request.local_addr(),
        request.auth_info().map(|auth| auth.security_level()),
    );
    answer(StatusCode::OK, text)
}

#[test]
fn a_service_reads_what_the_connection_knows() {
    rt::test(|| async {
        let server = start(HttpServer::builder().add_service("/peer", peer)).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let client = tcp.local_addr();
        send(&mut tcp, get("/peer").as_bytes()).await;
        let answer = read_answer(&mut tcp, false).await.unwrap();
        let expected = format!("Some({client}) Some({}) Some(NoSecurity)", server.addr);
        assert_eq!(answer.text(), expected);
        // A request no server handled knows nothing.
        let bare = Request::new(());
        assert!(bare.remote_addr().is_none() && bare.local_addr().is_none());
        assert!(bare.auth_info().is_none());
        server.shutdown().await;
    });
}
