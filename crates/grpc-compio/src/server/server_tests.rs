//! The server's connection plumbing, below what the end-to-end tests reach:
//! how connections and listeners print, the shared I/O a closing connection
//! lingers on, and the end of an external acceptor's stream.

use std::io::IoSlice;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use tokio::io::AsyncWrite;

use super::conn::Conn;
use super::incoming::{Accepted, ExternalIncoming};
use super::linger;
use super::listener::Listener;
use crate::rt;

fn noop() -> Context<'static> {
    Context::from_waker(std::task::Waker::noop())
}

/// Each kind of connection prints as its kind.
#[test]
fn connections_print_their_kind() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().unwrap();
        let listener = rt::TcpListener::bind(any).await.unwrap();
        let tcp = rt::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        assert!(format!("{:?}", Conn::Tcp(tcp)).starts_with("Tcp("));

        #[cfg(feature = "client")]
        {
            let in_process = crate::transport::in_process::InProcessListener::new();
            let duplex = crate::transport::in_process::connect(in_process.id()).unwrap();
            assert_eq!(
                format!("{:?}", Conn::InProcess(duplex)),
                "InProcess(DuplexStream { .. })"
            );
        }

        let custom = Conn::Custom(Box::new(tokio::io::duplex(64).0));
        assert_eq!(format!("{custom:?}"), "Custom");

        #[cfg(all(unix, not(compio_sim)))]
        {
            let path = std::env::temp_dir().join(format!(
                "grpc-compio-conn-debug-{}.sock",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&path);
            let unix = rt::UnixListener::bind(&path).await.unwrap();
            let stream = rt::UnixStream::connect(&path).await.unwrap();
            assert!(format!("{:?}", Conn::Unix(stream)).starts_with("Unix("));
            drop(unix);
            let _ = std::fs::remove_file(&path);
        }
    });
}

/// An accepted connection prints its addresses; an external acceptor its
/// queue; a listener of incoming connections its kind.
#[test]
fn accepted_connections_and_acceptors_print_their_state() {
    rt::test(|| async {
        let remote = "10.0.0.1:1000".parse().unwrap();
        let local = "10.0.0.2:2000".parse().unwrap();
        let accepted = Accepted::new(tokio::io::duplex(64).0)
            .with_remote_addr(remote)
            .with_local_addr(local);
        assert_eq!(
            format!("{accepted:?}"),
            "Accepted { remote: Some(10.0.0.1:1000), local: Some(10.0.0.2:2000), custom: true }"
        );
        let (listener, acceptor) = Listener::external();
        acceptor.hand_over(accepted).unwrap();
        assert_eq!(
            format!("{acceptor:?}"),
            "ExternalAcceptor { queued: 1, closed: false }"
        );
        assert!(format!("{listener:?}").contains("Incoming(Incoming)"));
        assert_eq!(listener.local_path(), None);
    });
}

/// Once every acceptor is gone, the stream of handed-over connections ends
/// after the ones queued.
#[test]
fn the_external_stream_ends_with_its_acceptors() {
    let (mut incoming, acceptor) = ExternalIncoming::new();
    let other = acceptor.clone();
    acceptor
        .hand_over(Accepted::new(tokio::io::duplex(64).0))
        .unwrap();
    drop(acceptor);
    let mut cx = noop();
    assert!(matches!(
        Pin::new(&mut incoming).poll_next(&mut cx),
        Poll::Ready(Some(Ok(_)))
    ));
    assert!(Pin::new(&mut incoming).poll_next(&mut cx).is_pending());
    drop(other);
    assert!(matches!(
        Pin::new(&mut incoming).poll_next(&mut cx),
        Poll::Ready(None)
    ));
}

/// A connection handed over once the listener is gone comes back with the
/// error.
#[test]
fn a_connection_handed_over_too_late_comes_back() {
    let (incoming, acceptor) = ExternalIncoming::new();
    drop(incoming);
    assert!(acceptor.is_closed());
    let remote = "10.0.0.1:1000".parse().unwrap();
    let late = Accepted::new(tokio::io::duplex(64).0).with_remote_addr(remote);
    let error = acceptor.hand_over(late).expect_err("the listener is gone");
    assert_eq!(error.to_string(), "the server's listener is gone");
    assert_eq!(error.into_inner().remote_addr(), Some(remote));
}

/// h2's handle writes vectored as the socket does.
#[test]
fn shared_io_writes_vectored() {
    let (mut h2, _closing) = linger::Shared::new(Vec::<u8>::new());
    assert!(h2.is_write_vectored());
    let bufs = [IoSlice::new(b"ab"), IoSlice::new(b"c")];
    let written = Pin::new(&mut h2).poll_write_vectored(&mut noop(), &bufs);
    assert!(matches!(written, Poll::Ready(Ok(3))));
}

/// Closing leaves alone a connection h2 still holds.
#[test]
fn closing_leaves_a_connection_h2_still_holds() {
    rt::test(|| async {
        let (io, _client) = tokio::io::duplex(64);
        let (mut h2, closing) = linger::Shared::new(io);
        linger::close(closing).await;
        // Still open: h2 writes on.
        let written = Pin::new(&mut h2).poll_write(&mut noop(), b"more");
        assert!(matches!(written, Poll::Ready(Ok(4))));
        assert!(Pin::new(&mut h2).poll_shutdown(&mut noop()).is_ready());
    });
}

/// A service that says nothing about its methods holds none of them safe
/// to replay from 0-RTT, and knows none of their kinds.
#[test]
fn a_service_holds_no_method_idempotent_by_default() {
    struct Plain;
    impl super::Service for Plain {
        async fn call(&self, _call: super::Call) -> crate::Status {
            crate::Status::new(crate::Code::Unimplemented, "")
        }
    }
    let plain = Plain;
    assert!(!super::Service::is_idempotent(&plain, "/pkg.Svc/Get"));
    assert!(super::Service::call_type(&plain, "/pkg.Svc/Get").is_none());
}

/// A Unix listener dropped without `close` still removes its socket file.
#[cfg(all(unix, not(compio_sim)))]
#[test]
fn a_dropped_unix_listener_removes_its_socket_file() {
    rt::test(|| async {
        let path =
            std::env::temp_dir().join(format!("grpc-compio-unix-drop-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = super::unix::UnixListener::bind(&path).await.unwrap();
        assert_eq!(listener.path(), path);
        assert!(path.exists());
        drop(listener);
        assert!(!path.exists(), "the socket file is gone");
    });
}
