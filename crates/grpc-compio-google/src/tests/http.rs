//! The HTTP/1.1 client: the sans-IO writer and parser, then real exchanges.

use std::sync::Arc;
use std::time::Duration;

use grpc_compio::rt;
use rustls::RootCertStore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::fake::{FakeServer, closed_uri, reply};
use crate::http::{HttpClient, Request, encode, form_encode, parse, query_encode};

fn ok(buf: &[u8], eof: bool) -> Vec<u8> {
    parse(buf, eof).unwrap().unwrap().body
}

fn fails(buf: &[u8], eof: bool) -> String {
    parse(buf, eof).unwrap_err().0
}

#[test]
fn encodes_a_get() {
    let request = Request::get("http://example.com:8080/a?b=c".parse().unwrap())
        .header("Metadata-Flavor", "Google");
    assert_eq!(
        String::from_utf8(encode(&request).unwrap()).unwrap(),
        "GET /a?b=c HTTP/1.1\r\nHost: example.com:8080\r\nConnection: close\r\n\
         Content-Length: 0\r\nMetadata-Flavor: Google\r\n\r\n"
    );
    let root = Request::get("http://example.com".parse().unwrap());
    assert!(
        String::from_utf8(encode(&root).unwrap())
            .unwrap()
            .starts_with("GET / HTTP/1.1\r\n")
    );
}

#[test]
fn encodes_a_form_post() {
    let request = Request::post_form(
        "https://example.com/token".parse().unwrap(),
        &[("a", "x y"), ("b", "1&2=3~-._")],
    );
    let text = String::from_utf8(encode(&request).unwrap()).unwrap();
    assert!(text.starts_with("POST /token HTTP/1.1\r\n"), "{text}");
    assert!(text.contains("Content-Type: application/x-www-form-urlencoded\r\n"));
    assert!(text.contains("Content-Length: 23\r\n"));
    assert!(text.ends_with("\r\n\r\na=x%20y&b=1%262%3D3~-._"));
}

#[test]
fn refuses_bad_requests() {
    let no_host = Request::get("/path".parse().unwrap());
    assert!(encode(&no_host).unwrap_err().0.contains("no host"));
    let split = Request::get("http://h/".parse().unwrap()).header("X", "a\r\nb: c");
    assert!(encode(&split).unwrap_err().0.contains("line break"));
}

#[test]
fn form_and_query_encoding() {
    assert_eq!(form_encode(&[]), "");
    assert_eq!(form_encode(&[("k", "v")]), "k=v");
    assert_eq!(query_encode("https://a.b/c?d"), "https%3A%2F%2Fa.b%2Fc%3Fd");
}

#[test]
fn parses_content_length_bodies() {
    let full = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-A:  b \r\n\r\nhello";
    let response = parse(full, false).unwrap().unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(response.header("x-a"), Some("b"));
    assert_eq!(response.header("missing"), None);
    assert_eq!(response.body, b"hello");
    // Bytes past the body are ignored.
    assert_eq!(
        ok(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhello", false),
        b"he"
    );
    assert_eq!(parse(&full[..full.len() - 1], false).unwrap(), None);
    assert!(fails(&full[..full.len() - 1], true).contains("before the response body ended"));
    assert!(
        fails(b"HTTP/1.1 200 OK\r\nContent-Length: x\r\n\r\n", false).contains("content-length")
    );
    assert!(
        fails(
            b"HTTP/1.1 200 OK\r\nContent-Length: 99999999\r\n\r\n",
            false
        )
        .contains("too large")
    );
}

#[test]
fn parses_heads() {
    assert_eq!(parse(b"HTTP/1.1 200 OK\r\n", false).unwrap(), None);
    assert!(fails(b"HTTP/1.1 200 OK\r\n", true).contains("before the response head ended"));
    assert!(fails(b"NOT HTTP\r\n\r\n", false).contains("invalid response"));
    assert!(fails(b"HTTP/1.1 200 OK\r\nX: \xff\r\n\r\n", false).contains("not UTF-8"));
    assert!(fails(b"HTTP/1.1 100 Continue\r\n\r\n", false).contains("interim"));
    assert_eq!(ok(b"HTTP/1.1 204 No Content\r\n\r\n", false), b"");
    assert_eq!(ok(b"HTTP/1.1 304 Not Modified\r\n\r\n", false), b"");
    let mut huge = b"HTTP/1.1 200 OK\r\n".to_vec();
    huge.extend(std::iter::repeat_n(b'a', 17 * 1024));
    assert!(fails(&huge, false).contains("head too large"));
    let mut long_head = b"HTTP/1.1 200 OK\r\n".to_vec();
    for i in 0..60 {
        long_head.extend(format!("X-{i}: {}\r\n", "v".repeat(300)).bytes());
    }
    long_head.extend(b"\r\n");
    assert!(fails(&long_head, false).contains("head too large"));
}

#[test]
fn parses_chunked_bodies() {
    let full = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
                 5;ext=1\r\nhello\r\n1\r\n!\r\n0\r\nTrailer: x\r\n\r\n";
    assert_eq!(ok(full, false), b"hello!");
    for cut in [50, 58, 62, full.len() - 1] {
        assert_eq!(parse(&full[..cut], false).unwrap(), None, "cut at {cut}");
        assert!(
            fails(&full[..cut], true).contains("chunked body"),
            "cut at {cut}"
        );
    }
    let head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    let with = |body: &[u8]| [head.as_slice(), body].concat();
    assert!(fails(&with(b"zz\r\n"), false).contains("invalid chunk size"));
    assert!(fails(&with(b"\xff\r\n"), false).contains("invalid chunk size"));
    assert!(fails(&with(b"2\r\nabX\r\n"), false).contains("CRLF"));
    assert!(fails(&with(b"200000\r\n"), false).contains("too large"));
}

#[test]
fn parses_bodies_read_until_close() {
    let head = b"HTTP/1.1 200 OK\r\n\r\nall of it".to_vec();
    assert_eq!(parse(&head, false).unwrap(), None);
    assert_eq!(ok(&head, true), b"all of it");
    let mut huge = b"HTTP/1.1 200 OK\r\n\r\n".to_vec();
    huge.extend(std::iter::repeat_n(b'a', 1024 * 1024 + 1));
    assert!(fails(&huge, false).contains("too large"));
}

#[test]
fn sends_over_tcp() {
    rt::test(|| async {
        let server = FakeServer::start(|r| {
            Some(reply(
                200,
                &[("X-Echo", &r.body)],
                &format!("{} {}", r.method, r.path),
            ))
        })
        .await;
        let uri = format!("{}token", server.uri()).parse().unwrap();
        let response = HttpClient::default()
            .send(Request::post_form(uri, &[("a", "b")]))
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.header("x-echo"), Some("a=b"));
        assert_eq!(response.body, b"POST /token");
    });
}

#[test]
fn reports_connection_errors() {
    rt::test(|| async {
        let client = HttpClient::default();
        let refused = client.send(Request::get(closed_uri().await)).await;
        assert!(refused.unwrap_err().0.contains("cannot connect"));
        let scheme = client
            .send(Request::get("ftp://127.0.0.1/".parse().unwrap()))
            .await;
        assert!(scheme.unwrap_err().0.contains("not http or https"));
        let unparsable = client
            .send(Request::get("http://127.0.0.1/".parse().unwrap()).header("X", "\n"))
            .await;
        assert!(unparsable.unwrap_err().0.contains("line break"));
    });
}

#[cfg(not(compio_sim))]
#[test]
fn reports_resolution_errors() {
    rt::test(|| async {
        let client = HttpClient::default();
        let unknown = client
            .send(Request::get(
                "http://no-such-host.invalid/".parse().unwrap(),
            ))
            .await;
        assert!(unknown.unwrap_err().0.contains("no-such-host.invalid"));
    });
}

#[test]
fn times_out() {
    rt::test(|| async {
        let server = FakeServer::start(|_| None).await;
        let client = HttpClient::default().timeout(Duration::from_millis(200));
        let result = client.send(Request::get(server.uri())).await;
        assert!(result.unwrap_err().0.contains("timed out"));
    });
}

#[test]
fn reports_a_connection_closed_early() {
    rt::test(|| async {
        let server = FakeServer::start(|_| {
            Some(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nshort".to_vec())
        })
        .await;
        let result = HttpClient::default().send(Request::get(server.uri())).await;
        assert!(
            result
                .unwrap_err()
                .0
                .contains("before the response body ended")
        );
    });
}

/// A TLS server for `127.0.0.1` answering one fixed response, and the root
/// that trusts it.
async fn tls_server() -> (std::net::SocketAddr, RootCertStore, rt::JoinHandle<()>) {
    tls_server_with(true).await
}

/// As [`tls_server`]; with `answer` false, it reads the request and closes the
/// connection without a response or TLS's `close_notify`.
async fn tls_server_with(
    answer: bool,
) -> (std::net::SocketAddr, RootCertStore, rt::JoinHandle<()>) {
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let key = rustls_pki_types::PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into());
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = rt::spawn(async move {
        let mut tasks = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tasks.push(rt::spawn(async move {
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                let mut buf = [0u8; 4096];
                let _ = tls.read(&mut buf).await;
                if !answer {
                    return;
                }
                let _ = tls.write_all(&reply(200, &[], "secure")).await;
                let _ = tls.shutdown().await;
            }));
        }
    });
    (addr, roots, serving)
}

#[test]
fn sends_over_tls() {
    rt::test(|| async {
        let (addr, roots, _serving) = tls_server().await;
        let uri: http::Uri = format!("https://{addr}/").parse().unwrap();
        let response = HttpClient::with_roots(roots)
            .send(Request::get(uri.clone()))
            .await
            .unwrap();
        assert_eq!(response.body, b"secure");
        // The default roots don't trust the test's certificate.
        let untrusted = HttpClient::default().send(Request::get(uri)).await;
        assert!(untrusted.unwrap_err().0.contains("TLS handshake"));
    });
}

/// The client's `Debug` shows its timeout.
#[test]
fn debug_shows_the_timeout() {
    let client = HttpClient::default().timeout(Duration::from_millis(250));
    assert_eq!(format!("{client:?}"), "HttpClient { timeout: 250ms, .. }");
}

/// A TLS server that closes without a response or `close_notify` fails the
/// exchange with an I/O error.
#[test]
fn reports_a_tls_connection_closed_without_close_notify() {
    rt::test(|| async {
        let (addr, roots, _serving) = tls_server_with(false).await;
        let uri = format!("https://{addr}/").parse().unwrap();
        let error = HttpClient::with_roots(roots)
            .send(Request::get(uri))
            .await
            .unwrap_err()
            .0;
        assert!(error.starts_with("I/O: "), "{error}");
    });
}

/// An `https` host that resolves but isn't a TLS server name fails before
/// the handshake, naming it.
#[test]
fn refuses_a_host_that_is_not_a_tls_server_name() {
    rt::test(|| async {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        // `127.1` resolves to 127.0.0.1 but is neither an IP address nor a
        // DNS name to TLS.
        let uri = format!("https://127.1:{port}/").parse().unwrap();
        let error = HttpClient::default()
            .send(Request::get(uri))
            .await
            .unwrap_err()
            .0;
        assert!(
            error.starts_with("invalid server name \"127.1\""),
            "{error}"
        );
        drop(listener);
    });
}
