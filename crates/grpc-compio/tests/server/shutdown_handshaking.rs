//! A graceful shutdown with connections that never finished their
//! handshake: no HTTP/2 preface, part of one, or no TLS. They have no
//! calls to drain, so the server closes them at once and returns at once,
//! rather than lingering a second on each for a client that never closes
//! (#155), as gRPC C++ shuts down the handshake of a connection still
//! handshaking and grpc-go closes it. On compio and on compio-sim.

use crate::common;

use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::server::Server;
use grpc_compio::{Status, rt};
use tokio::io::AsyncWriteExt;

/// Well under the second a closed connection lingers for its client.
const PROMPT: Duration = Duration::from_millis(500);

fn answers() -> Script {
    script(|_call| async { Status::ok("") })
}

/// Shuts `server` down once its connection is in, and asserts it returns
/// promptly.
async fn returns_promptly(server: Running) {
    // Time for the server to take the connection in.
    rt::sleep(Duration::from_millis(100)).await;
    let start = rt::now();
    server.stop.fire();
    rt::timeout(Duration::from_secs(10), server.serving)
        .await
        .expect("the server returns")
        .unwrap()
        .unwrap();
    let took = rt::now() - start;
    assert!(took < PROMPT, "the shutdown took {took:?}");
}

/// The issue's repro: a TCP connection that sends nothing.
#[test]
fn a_silent_connection_does_not_hold_the_shutdown() {
    rt::test(|| async {
        let server = start(answers(), Server::builder()).await;
        let _silent = rt::TcpStream::connect(server.addr).await.unwrap();
        returns_promptly(server).await;
    });
}

/// A connection that sent part of the preface, then nothing.
#[test]
fn a_connection_with_half_a_preface_does_not_hold_the_shutdown() {
    rt::test(|| async {
        let server = start(answers(), Server::builder()).await;
        let mut half = rt::TcpStream::connect(server.addr).await.unwrap();
        half.write_all(b"PRI * HTTP/2.0\r\n").await.unwrap();
        half.flush().await.unwrap();
        returns_promptly(server).await;
    });
}

#[cfg(feature = "tls")]
mod tls {
    use super::*;
    use crate::certs;
    use std::sync::Arc;

    /// A TLS server's connection that sends no ClientHello.
    #[test]
    fn a_silent_connection_to_a_tls_server_does_not_hold_the_shutdown() {
        rt::test(|| async {
            let pki = certs::Pki::new();
            let server = start(
                answers(),
                Server::builder().tls_config(pki.server()).unwrap(),
            )
            .await;
            let _silent = rt::TcpStream::connect(server.addr).await.unwrap();
            returns_promptly(server).await;
        });
    }

    /// TLS done, then no HTTP/2 preface.
    #[test]
    fn a_connection_silent_after_tls_does_not_hold_the_shutdown() {
        rt::test(|| async {
            let pki = certs::Pki::new();
            let server = start(
                answers(),
                Server::builder().tls_config(pki.server()).unwrap(),
            )
            .await;
            let mut config = pki.rustls_client();
            config.alpn_protocols = vec![b"h2".to_vec()];
            let tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let _tls = tokio_rustls::TlsConnector::from(Arc::new(config))
                .connect(name, tcp)
                .await
                .unwrap();
            returns_promptly(server).await;
        });
    }
}

/// With HTTP/1 on, a silent connection whose protocol was never told.
#[cfg(feature = "http1")]
#[test]
fn a_silent_connection_to_an_http1_server_does_not_hold_the_shutdown() {
    rt::test(|| async {
        let server = start(answers(), Server::builder().accept_http1(true)).await;
        let _silent = rt::TcpStream::connect(server.addr).await.unwrap();
        returns_promptly(server).await;
    });
}
