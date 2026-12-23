//! The connection's failure paths, on a socket in memory that fails on cue.
//! Its happy paths run end to end in grpc-compio-web's tests.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{Peer, serve};
use crate::request::ConnectInfo;
use crate::rt;
use crate::server::builder::{Config, SlotRoutes};
use crate::server::shutdown::Shutdown;

/// How writes go.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Writes {
    Work,
    Fail,
    Zero,
    /// One byte at a time.
    Trickle,
}

/// Reads give `reads` in order, then the end; writes go as `writes` says.
struct Script {
    reads: VecDeque<io::Result<Vec<u8>>>,
    writes: Writes,
    written: Vec<u8>,
    /// After `reads`, wait (a client that stays) rather than end.
    stays: bool,
}

impl Script {
    fn new(reads: impl IntoIterator<Item = io::Result<Vec<u8>>>, writes: Writes) -> Self {
        Script {
            reads: reads.into_iter().collect(),
            writes,
            written: Vec::new(),
            stays: false,
        }
    }
}

impl AsyncRead for Script {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.reads.pop_front() {
            Some(Ok(bytes)) => {
                buf.put_slice(&bytes);
                Poll::Ready(Ok(()))
            }
            Some(Err(error)) => Poll::Ready(Err(error)),
            None if self.stays => Poll::Pending,
            None => Poll::Ready(Ok(())),
        }
    }
}

impl AsyncWrite for Script {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.writes {
            Writes::Work => {
                self.written.extend_from_slice(buf);
                Poll::Ready(Ok(buf.len()))
            }
            Writes::Fail => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Writes::Zero => Poll::Ready(Ok(0)),
            Writes::Trickle => {
                self.written.push(buf[0]);
                Poll::Ready(Ok(1))
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Serves `script` with no adapter (so every request is answered 505)
/// and `config`; gives back what was written.
async fn run(mut script: Script, config: Config) -> Vec<u8> {
    let shutdown = Shutdown::default();
    let goaway = shutdown.watch();
    let routes = Rc::new(SlotRoutes::default());
    let peer = Peer {
        info: ConnectInfo::default(),
        certs: None,
        extensions: None,
        socket: None,
        filter: None,
    };
    serve(
        &mut script,
        BytesMut::new(),
        peer,
        &routes,
        &config,
        &goaway,
    )
    .await;
    script.written
}

const REQUEST: &[u8] =
    b"POST /pkg.Svc/Call HTTP/1.1\r\nHost: h\r\nContent-Type: application/grpc\r\n\r\n";

/// A request after which the connection closes.
const CLOSING: &[u8] =
    b"POST /pkg.Svc/Call HTTP/1.1\r\nHost: h\r\nContent-Type: application/grpc\r\nConnection: close\r\n\r\n";

fn reset() -> io::Error {
    io::ErrorKind::ConnectionReset.into()
}

#[test]
fn a_read_failure_before_a_request_closes() {
    rt::test(|| async {
        let written = run(Script::new([Err(reset())], Writes::Work), Config::default()).await;
        assert!(written.is_empty());
    });
}

#[test]
fn a_write_failure_closes() {
    rt::test(|| async {
        for writes in [Writes::Fail, Writes::Zero] {
            let script = Script::new([Ok(CLOSING.to_vec())], writes);
            assert!(run(script, Config::default()).await.is_empty());
        }
    });
}

#[test]
fn a_read_failure_mid_body_closes() {
    rt::test(|| async {
        let head = b"POST /pkg.Svc/Call HTTP/1.1\r\nHost: h\r\nContent-Length: 10\r\n\r\n";
        let script = Script::new([Ok(head.to_vec()), Err(reset())], Writes::Work);
        let written = run(script, Config::default()).await;
        assert!(written.starts_with(b"HTTP/1.1 505 "), "{written:?}");
    });
}

#[test]
fn too_much_unread_body_closes() {
    rt::test(|| async {
        let mut first =
            b"POST /pkg.Svc/Call HTTP/1.1\r\nHost: h\r\nContent-Length: 100\r\n\r\n".to_vec();
        first.extend_from_slice(&[0; 50]);
        let mut rest = vec![0; 50];
        rest.extend_from_slice(REQUEST);
        let config = Config {
            initial_stream_window_size: 4,
            ..Config::default()
        };
        let written = run(Script::new([Ok(first), Ok(rest)], Writes::Work), config).await;
        // Answered once: the body past the window is not read on, so the
        // request after it never is.
        let text = String::from_utf8(written).unwrap();
        assert_eq!(text.matches("505").count(), 1, "{text}");
    });
}

#[test]
fn short_writes_still_send_everything() {
    rt::test(|| async {
        let mut script = Script::new([Ok(CLOSING.to_vec())], Writes::Trickle);
        script.stays = true;
        let written = run(script, Config::default()).await;
        assert_eq!(
            written,
            &b"HTTP/1.1 505 HTTP Version Not Supported\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"[..]
        );
    });
}

/// A client that closes its side right after its request has gone: the
/// connection closes without an answer, as it would cancel a call.
#[test]
fn a_client_that_closes_after_its_request_gets_no_answer() {
    rt::test(|| async {
        let script = Script::new([Ok(REQUEST.to_vec())], Writes::Work);
        assert!(run(script, Config::default()).await.is_empty());
    });
}
