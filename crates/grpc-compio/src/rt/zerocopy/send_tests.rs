//! [`TcpSender`] on a real socket whose peer is gone.

use std::time::Duration;

use super::*;
use crate::rt;

/// A send to a peer that reset the connection fails with the socket's
/// error.
#[test]
fn a_send_to_a_reset_peer_fails() {
    rt::test(|| async {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let socket = compio::net::TcpStream::connect(addr).await.unwrap();
        let (peer, _) = listener.accept().unwrap();
        // Closing with a zero linger resets the connection.
        socket2::SockRef::from(&peer)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(peer);
        let sender = TcpSender::new(socket);
        let data = Bytes::from(vec![7u8; 64 * 1024]);
        // The reset may land after a send or two; the kernel's buffer
        // bounds how many succeed.
        let mut failure = None;
        for _ in 0..1000 {
            if let Err(error) = sender.send(data.clone()).await {
                failure = Some(error);
                break;
            }
        }
        let error = failure.expect("a send to a reset peer fails");
        assert!(
            matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ),
            "{error}"
        );
    });
}
