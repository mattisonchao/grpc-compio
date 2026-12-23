//! With `accept_http1`, how a connection is told apart: TLS's ALPN decides
//! when the client offered one, otherwise the first bytes do. HTTP/2 goes on
//! to serve gRPC; HTTP/1.1 without an adapter is answered `505`. On compio.

use crate::common;

use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::server::Server;
use grpc_compio::{Code, Status, rt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

fn answers() -> Script {
    script(|_call| async { Status::ok("") })
}

/// One HTTP/1.1 request over `io`; the status line of the answer.
async fn http1_status<I: AsyncRead + AsyncWrite + Unpin>(mut io: I) -> String {
    io.write_all(
        b"POST /e2e.Slot/x HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
    )
    .await
    .unwrap();
    io.flush().await.unwrap();
    let mut answer = Vec::new();
    let _ = rt::timeout(Duration::from_secs(10), io.read_to_end(&mut answer)).await;
    let answer = String::from_utf8_lossy(&answer);
    answer.lines().next().unwrap_or_default().to_owned()
}

/// Plaintext HTTP/2: the preface tells, and the bytes read to tell go to h2.
#[test]
fn a_sniffed_http2_connection_serves_grpc() {
    rt::test(|| async {
        let server = start(answers(), Server::builder().accept_http1(true)).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request(&path("x"), &[]), framed(b"")).await;
        assert_eq!(a.code(), Code::Ok);
        drop(h2);
        server.shutdown().await;
    });
}

/// Plaintext HTTP/1.1 without an adapter: `505`.
#[test]
fn a_sniffed_http1_connection_is_answered_505() {
    rt::test(|| async {
        let server = start(answers(), Server::builder().accept_http1(true)).await;
        let tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let status = http1_status(tcp).await;
        assert!(status.starts_with("HTTP/1.1 505"), "{status}");
        server.shutdown().await;
    });
}

#[cfg(feature = "tls")]
mod tls {
    use std::sync::Arc;

    use super::*;
    use crate::certs;

    /// A TLS connection to a server taking HTTP/1.1 too, offering `alpn`.
    async fn tls_with_alpn(
        server: &Running,
        pki: &certs::Pki,
        alpn: &[u8],
    ) -> tokio_rustls::client::TlsStream<rt::TcpStream> {
        let mut config = pki.rustls_client();
        config.alpn_protocols = vec![alpn.to_vec()];
        let tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await
            .unwrap()
    }

    fn tls_server(pki: &certs::Pki) -> Server {
        Server::builder()
            .accept_http1(true)
            .tls_config(pki.server())
            .unwrap()
    }

    /// ALPN `h2` decides HTTP/2 without sniffing.
    #[test]
    fn alpn_h2_serves_grpc() {
        rt::test(|| async {
            let pki = certs::Pki::new();
            let server = start(answers(), tls_server(&pki)).await;
            let io = tls_with_alpn(&server, &pki, b"h2").await;
            let (send, conn) = h2::client::handshake(io).await.unwrap();
            rt::spawn(async move {
                let _ = conn.await;
            })
            .detach();
            let mut send = send;
            let a = call(&mut send, request(&path("x"), &[]), framed(b"")).await;
            assert_eq!(a.code(), Code::Ok);
            drop(send);
            server.shutdown().await;
        });
    }

    /// ALPN `http/1.1` decides HTTP/1.1 without sniffing: `505`.
    #[test]
    fn alpn_http1_is_answered_505() {
        rt::test(|| async {
            let pki = certs::Pki::new();
            let server = start(answers(), tls_server(&pki)).await;
            let io = tls_with_alpn(&server, &pki, b"http/1.1").await;
            let status = http1_status(io).await;
            assert!(status.starts_with("HTTP/1.1 505"), "{status}");
            server.shutdown().await;
        });
    }
}
