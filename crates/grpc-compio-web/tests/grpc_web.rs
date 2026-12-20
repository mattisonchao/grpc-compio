//! grpc-web end to end: a grpc-web client of our own, over HTTP/1.1 (raw
//! bytes on a socket) and over HTTP/2 (h2), against a real server with
//! [`GrpcWebLayer`]. Unary and server-streaming calls, binary and text,
//! errors, CORS, keep-alive and pipelining. Runs on compio and on
//! compio-sim.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Request, Response, Status, rt};
use grpc_compio_web::{Cors, GrpcWebLayer};
use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// `Echo` echoes; `Slow` echoes after 300 ms; `Late` reads its request
/// only after 300 ms; `Count` streams
/// `0..value`; `Fail` fails at once, unread; `FailLate` sends one message,
/// then fails.
struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Echo/Echo" => {
                grpc.unary(call, |req: Request<Num>| async move {
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/Count" => {
                grpc.server_streaming(call, |req: Request<Num>| async move {
                    let n = req.into_inner().value;
                    let items = (0..n).map(|value| Ok(Num { value }));
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Echo/Late" => {
                // Reads nothing for a while.
                rt::sleep(Duration::from_millis(300)).await;
                grpc.unary(call, |req: Request<Num>| async move {
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/Slow" => {
                grpc.unary(call, |req: Request<Num>| async move {
                    rt::sleep(Duration::from_millis(300)).await;
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/FailLate" => {
                grpc.server_streaming(call, |_req: Request<Num>| async move {
                    let items = [Ok(Num { value: 7 }), Err(Status::aborted("late"))];
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            _ => Status::not_found("nope"),
        }
    }
}

#[derive(Clone, Default)]
struct Stop(Rc<RefCell<(bool, Option<Waker>)>>);

impl Stop {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct Running {
    addr: SocketAddr,
    stop: Stop,
}

async fn start(mut server: Server) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Stop::default();
    let router = server.add_service(Echo);
    rt::spawn(router.serve_with_listener(listener, stop.clone().wait())).detach();
    Running { addr, stop }
}

async fn start_web() -> Running {
    start(
        Server::builder()
            .accept_http1(true)
            .http_adapter(GrpcWebLayer::new()),
    )
    .await
}

/// A grpc-web request body: one message, framed, base64 for `text`.
fn web_body(value: i64, text: bool) -> Vec<u8> {
    let message = Num { value }.encode_to_vec();
    let mut framed = vec![0u8];
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(&message);
    if text {
        STANDARD.encode(framed).into_bytes()
    } else {
        framed
    }
}

/// A grpc-web response body, split into its messages and trailers.
#[derive(Debug, Default)]
struct WebResponse {
    messages: Vec<i64>,
    trailers: Vec<(String, String)>,
}

impl WebResponse {
    fn trailer(&self, name: &str) -> Option<&str> {
        self.trailers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// Splits a grpc-web response body (decoded from base64 first for `text`,
/// in its padded pieces).
fn parse_web(body: &[u8], text: bool) -> WebResponse {
    let mut bytes = if text {
        let mut decoded = Vec::new();
        let mut start = 0;
        for end in (4..=body.len()).step_by(4) {
            if body[end - 1] == b'=' || end == body.len() {
                decoded.extend(STANDARD.decode(&body[start..end]).unwrap());
                start = end;
            }
        }
        Bytes::from(decoded)
    } else {
        Bytes::copy_from_slice(body)
    };
    let mut response = WebResponse::default();
    while bytes.has_remaining() {
        let flag = bytes.get_u8();
        let len = bytes.get_u32() as usize;
        let frame = bytes.split_to(len);
        if flag & 0x80 != 0 {
            for line in std::str::from_utf8(&frame).unwrap().split("\r\n") {
                if let Some((name, value)) = line.split_once(':') {
                    response
                        .trailers
                        .push((name.trim().to_owned(), value.trim().to_owned()));
                }
            }
        } else {
            response.messages.push(Num::decode(frame).unwrap().value);
        }
    }
    response
}

/// One HTTP/1.1 response as read off the wire.
#[derive(Debug)]
struct H1Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl H1Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// A raw HTTP/1.1 connection.
struct H1<I = rt::TcpStream> {
    io: I,
    buf: BytesMut,
}

impl H1 {
    async fn connect(addr: SocketAddr) -> Self {
        H1::over(rt::TcpStream::connect(addr).await.unwrap())
    }
}

impl<I: AsyncRead + AsyncWrite + Unpin> H1<I> {
    fn over(io: I) -> Self {
        H1 {
            io,
            buf: BytesMut::new(),
        }
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.io.write_all(bytes).await.unwrap();
        self.io.flush().await.unwrap();
    }

    /// Reads more; false at the end of the connection.
    async fn fill(&mut self) -> bool {
        let mut chunk = [0u8; 4096];
        let n = self.io.read(&mut chunk).await.unwrap_or(0);
        self.buf.extend_from_slice(&chunk[..n]);
        n > 0
    }

    async fn line(&mut self) -> String {
        loop {
            if let Some(end) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let line = self.buf.split_to(end + 2);
                return String::from_utf8(line[..end].to_vec()).unwrap();
            }
            assert!(
                self.fill().await,
                "connection ended mid-line, after {:?}",
                String::from_utf8_lossy(&self.buf[..self.buf.len().min(200)])
            );
        }
    }

    async fn exact(&mut self, n: usize) -> Vec<u8> {
        while self.buf.len() < n {
            assert!(self.fill().await, "connection ended mid-body");
        }
        self.buf.split_to(n).to_vec()
    }

    /// Reads one response: head, then a chunked or empty body.
    async fn response(&mut self) -> H1Response {
        let status_line = self.line().await;
        let status = status_line
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("a status line");
        let mut headers = Vec::new();
        loop {
            let line = self.line().await;
            if line.is_empty() {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.push((name.trim().to_owned(), value.trim().to_owned()));
        }
        let mut response = H1Response {
            status,
            headers,
            body: Vec::new(),
        };
        if response.header("transfer-encoding") == Some("chunked") {
            loop {
                let size = usize::from_str_radix(&self.line().await, 16).unwrap();
                if size == 0 {
                    // No trailer fields from this server.
                    assert_eq!(self.line().await, "");
                    break;
                }
                response.body.extend(self.exact(size).await);
                assert_eq!(self.line().await, "");
            }
        } else if let Some(length) = response.header("content-length") {
            let length = length.parse().unwrap();
            response.body = self.exact(length).await;
        }
        response
    }

    /// Whether the server closed the connection (nothing more to read).
    async fn closed(&mut self) -> bool {
        self.buf.is_empty() && !self.fill().await
    }
}

/// A grpc-web POST of `body` to `path`, with `content_type`.
fn web_request(path: &str, content_type: &str, body: &[u8], extra: &str) -> Vec<u8> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: {content_type}\r\nX-Grpc-Web: 1\r\nContent-Length: {}\r\n{extra}\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    request
}

#[test]
fn unary_over_http1_keeps_the_connection() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        for value in [5, 6] {
            let body = web_body(value, false);
            h1.send(&web_request(
                "/test.Echo/Echo",
                "application/grpc-web+proto",
                &body,
                "",
            ))
            .await;
            let response = h1.response().await;
            assert_eq!(response.status, 200);
            assert_eq!(
                response.header("content-type"),
                Some("application/grpc-web+proto")
            );
            let web = parse_web(&response.body, false);
            assert_eq!(web.messages, [value]);
            assert_eq!(web.trailer("grpc-status"), Some("0"));
        }
        server.stop.fire();
    });
}

#[test]
fn text_and_streaming_over_http1() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(3, true);
        h1.send(&web_request(
            "/test.Echo/Count",
            "application/grpc-web-text",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(
            response.header("content-type"),
            Some("application/grpc-web-text")
        );
        let web = parse_web(&response.body, true);
        assert_eq!(web.messages, [0, 1, 2]);
        assert_eq!(web.trailer("grpc-status"), Some("0"));

        let body = web_body(4, false);
        h1.send(&web_request(
            "/test.Echo/Count",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages, [0, 1, 2, 3]);
        server.stop.fire();
    });
}

#[test]
fn errors_in_headers_or_in_the_trailers_frame() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        // Trailers-Only: the status in the headers, no body.
        h1.send(&web_request(
            "/test.Echo/Fail",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 200);
        assert_eq!(response.header("grpc-status"), Some("5"));
        assert_eq!(response.header("grpc-message"), Some("nope"));
        assert_eq!(response.header("content-length"), Some("0"));
        assert!(response.body.is_empty());

        // After a message: the status in the trailers frame.
        h1.send(&web_request(
            "/test.Echo/FailLate",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages, [7]);
        assert_eq!(web.trailer("grpc-status"), Some("10"));
        assert_eq!(web.trailer("grpc-message"), Some("late"));

        // An unknown service.
        h1.send(&web_request(
            "/test.None/X",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("12"));

        // Broken base64: INTERNAL.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web-text",
            b"!!!!",
            "",
        ))
        .await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("13"));
        server.stop.fire();
    });
}

#[test]
fn cors_preflight_and_origins() {
    rt::test(|| async {
        let cors = Cors::new().allow_origins(["https://app.example"]);
        let server = start(
            Server::builder()
                .accept_http1(true)
                .http_adapter(GrpcWebLayer::new().cors(cors)),
        )
        .await;
        let mut h1 = H1::connect(server.addr).await;
        h1.send(
            b"OPTIONS /test.Echo/Echo HTTP/1.1\r\nHost: test\r\nOrigin: https://app.example\r\nAccess-Control-Request-Method: POST\r\nAccess-Control-Request-Headers: x-grpc-web, content-type\r\n\r\n",
        )
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 204);
        assert_eq!(
            response.header("access-control-allow-origin"),
            Some("https://app.example")
        );
        assert_eq!(
            response.header("access-control-allow-headers"),
            Some("x-grpc-web, content-type")
        );
        assert_eq!(response.header("access-control-max-age"), Some("86400"));

        // The call itself, from that origin, can read the status headers.
        let body = web_body(9, false);
        let extra = "Origin: https://app.example\r\n";
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            extra,
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(
            response.header("access-control-allow-origin"),
            Some("https://app.example")
        );
        assert!(
            response
                .header("access-control-expose-headers")
                .unwrap()
                .contains("grpc-status")
        );
        assert_eq!(parse_web(&response.body, false).messages, [9]);

        // Another origin is refused.
        let extra = "Origin: https://evil.example\r\n";
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            extra,
        ))
        .await;
        assert_eq!(h1.response().await.status, 403);
        server.stop.fire();
    });
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let mut both = web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(1, false),
            "",
        );
        both.extend(web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(2, false),
            "",
        ));
        h1.send(&both).await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [1]);
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [2]);
        server.stop.fire();
    });
}

#[test]
fn chunked_requests_and_connection_close() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(42, false);
        let (first, second) = body.split_at(3);
        let mut request = b"POST /test.Echo/Echo HTTP/1.1\r\nHost: test\r\nContent-Type: application/grpc-web\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
        for piece in [first, second] {
            request.extend(format!("{:x}\r\n", piece.len()).into_bytes());
            request.extend_from_slice(piece);
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"0\r\n\r\n");
        h1.send(&request).await;
        let response = h1.response().await;
        assert_eq!(response.header("connection"), Some("close"));
        assert_eq!(parse_web(&response.body, false).messages, [42]);
        assert!(h1.closed().await, "the server closes after the response");
        server.stop.fire();
    });
}

#[test]
fn plain_grpc_and_bad_requests_over_http1_are_refused() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 505);
        // The connection goes on.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [1]);

        h1.send(b"POST / HTTP/1.1\r\nContent-Length: x\r\n\r\n")
            .await;
        let response = h1.response().await;
        assert_eq!(response.status, 400);
        assert!(h1.closed().await);
        server.stop.fire();
    });
}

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

/// The head of a grpc-web POST whose body (of `length` bytes) follows
/// separately.
fn web_head(path: &str, length: usize, extra: &str) -> Vec<u8> {
    format!(
        "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: application/grpc-web\r\nContent-Length: {length}\r\n{extra}\r\n"
    )
    .into_bytes()
}

#[test]
fn an_idle_connection_times_out() {
    rt::test(|| async {
        let server = start(
            Server::builder()
                .accept_http1(true)
                .handshake_timeout(Duration::from_millis(200))
                .http_adapter(GrpcWebLayer::new()),
        )
        .await;
        let mut h1 = H1::connect(server.addr).await;
        // Its first bytes tell HTTP/1.1; then nothing more comes.
        h1.send(b"G").await;
        let closed = rt::timeout(Duration::from_secs(5), h1.closed()).await;
        assert_eq!(closed.ok(), Some(true));
        server.stop.fire();
    });
}

#[test]
fn a_client_gone_mid_body_ends_the_call() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let mut request = web_head("/test.Echo/Echo", 100, "");
        request.extend_from_slice(b"\x00\x00");
        h1.send(&request).await;
        drop(h1);
        // The server is still well.
        let mut h1 = H1::connect(server.addr).await;
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(3, false),
            "",
        ))
        .await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [3]);
        server.stop.fire();
    });
}

/// Refuses every call to `/test.Echo/Denied`.
struct DenyOne;

impl grpc_compio::server::CallFilter for DenyOne {
    fn check(&self, call: &grpc_compio::server::IncomingCall<'_>) -> Result<(), Status> {
        if call.path() == "/test.Echo/Denied" {
            return Err(Status::permission_denied("denied"));
        }
        Ok(())
    }
}

#[test]
fn heads_and_filters_refuse_over_http1() {
    rt::test(|| async {
        let server = start(
            Server::builder()
                .accept_http1(true)
                .call_filter(DenyOne)
                .http_adapter(GrpcWebLayer::new()),
        )
        .await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        // A malformed grpc-timeout: refused by the head checks.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            "Grpc-Timeout: soon\r\n",
        ))
        .await;
        let response = h1.response().await;
        let code = response.header("grpc-status").expect("a status");
        assert_ne!(code, "0");
        assert_eq!(
            response.header("content-type"),
            Some("application/grpc-web")
        );
        // A call filter.
        h1.send(&web_request(
            "/test.Echo/Denied",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("7"));
        server.stop.fire();
    });
}

#[test]
fn a_shutdown_mid_call_closes_after_the_response() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        h1.send(&web_request(
            "/test.Echo/Slow",
            "application/grpc-web",
            &web_body(4, false),
            "",
        ))
        .await;
        rt::sleep(Duration::from_millis(100)).await;
        server.stop.fire();
        let response = h1.response().await;
        assert_eq!(response.header("connection"), Some("close"));
        assert_eq!(parse_web(&response.body, false).messages, [4]);
        assert!(h1.closed().await);
    });
}

#[test]
fn a_body_the_call_leaves_unread_is_read_past() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        // `Fail` answers before the body arrives; the rest of the body is
        // read past and the connection goes on.
        h1.send(&web_head("/test.Echo/Fail", 10, "")).await;
        let response = h1.response().await;
        assert_eq!(response.header("grpc-status"), Some("5"));
        h1.send(&[0u8; 4]).await;
        rt::sleep(Duration::from_millis(50)).await;
        h1.send(&[0u8; 6]).await;
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(5, false),
            "",
        ))
        .await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [5]);

        // Past the window, the server closes instead.
        let big = 3 * 1024 * 1024;
        h1.send(&web_head("/test.Echo/Fail", big, "")).await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("5"));
        let chunk = vec![0u8; 64 * 1024];
        let mut sent = 0;
        while sent < big {
            let write = async {
                h1.io.write_all(&chunk).await?;
                h1.io.flush().await
            };
            if rt::timeout(Duration::from_secs(5), write)
                .await
                .map_or(true, |written| written.is_err())
            {
                break;
            }
            sent += chunk.len();
        }
        assert!(h1.closed().await || sent < big);
        server.stop.fire();
    });
}

#[test]
fn a_slow_reader_holds_the_response_back() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let n = 100_000;
        h1.send(&web_request(
            "/test.Echo/Count",
            "application/grpc-web",
            &web_body(n, false),
            "",
        ))
        .await;
        // The client reads nothing for a while: the server's writes wait.
        rt::sleep(Duration::from_millis(200)).await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages.len(), n as usize);
        assert_eq!(web.trailer("grpc-status"), Some("0"));
        server.stop.fire();
    });
}

#[test]
fn reading_ahead_stops_at_the_head_limit() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        // A slow call, then more than a head's worth of the next request.
        h1.send(&web_request(
            "/test.Echo/Slow",
            "application/grpc-web",
            &web_body(6, false),
            "",
        ))
        .await;
        let mut next = b"POST /test.Echo/Echo HTTP/1.1\r\nX-Pad: ".to_vec();
        next.extend(std::iter::repeat_n(b'a', 20 * 1024));
        // The server may close before it has read all of it.
        if h1.io.write_all(&next).await.is_ok() {
            let _ = h1.io.flush().await;
        }
        let response = h1.response().await;
        assert_eq!(parse_web(&response.body, false).messages, [6]);
        // The next head is too big: 431, and the connection closes.
        assert_eq!(h1.response().await.status, 431);
        assert!(h1.closed().await);
        server.stop.fire();
    });
}

#[test]
fn a_message_bigger_than_the_window() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        // `value: 9` and a 2 MiB field the server doesn't know (and skips),
        // to a call that reads late: more than the 1 MiB the server lets a
        // call hold unread, so reading waits for it.
        let filler = 2 * 1024 * 1024;
        let mut message = vec![0x08, 9, 0x12];
        let mut len = filler;
        while len >= 0x80 {
            message.push((len as u8 & 0x7f) | 0x80);
            len >>= 7;
        }
        message.push(len as u8);
        message.resize(message.len() + filler, 0);
        let mut body = vec![0u8];
        body.extend_from_slice(&(message.len() as u32).to_be_bytes());
        body.extend_from_slice(&message);
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages, [9]);
        assert_eq!(web.trailer("grpc-status"), Some("0"));
        server.stop.fire();
    });
}
