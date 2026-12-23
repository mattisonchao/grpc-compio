use std::cell::Cell;
use std::collections::VecDeque;

use super::*;

/// Accepts the connections of `sockets` in turn, from a fixed peer.
fn accepting(
    sockets: VecDeque<io::Result<u32>>,
) -> impl FnMut() -> std::future::Ready<io::Result<(u32, SocketAddr)>> {
    let mut sockets = sockets;
    move || {
        let next = sockets.pop_front().expect("no more connections to accept");
        std::future::ready(next.map(|socket| (socket, "127.0.0.1:9".parse().unwrap())))
    }
}

// A connection reset while it waited in the backlog is still handed over,
// and reading its addresses then fails: ENOTCONN on Linux, EINVAL on macOS.
// That error is the connection's, not the listener's: the connection is
// dropped and the next one taken, so no errno of it can end serving. EINVAL
// is one `is_temporary` doesn't list.
#[test]
fn a_connection_that_cant_be_set_up_is_dropped_and_the_next_one_taken() {
    crate::rt::test(|| async {
        let tried = Cell::new(0);
        let accept = accepting(VecDeque::from([Ok(1), Ok(2)]));
        let set_up = |socket: u32| {
            tried.set(tried.get() + 1);
            if socket == 1 {
                return Err(io::ErrorKind::InvalidInput.into()); // EINVAL
            }
            Ok(socket * 10)
        };
        let (stream, _peer) = accept_set_up(accept, set_up)
            .await
            .expect("the second connection is set up");
        assert_eq!((stream, tried.get()), (20, 2));
    });
}

// An error of the accept itself is the listener's: the server decides on it.
#[test]
fn an_accept_error_is_returned() {
    crate::rt::test(|| async {
        let accept = accepting(VecDeque::from([
            Err(io::ErrorKind::PermissionDenied.into()),
        ]));
        let error = accept_set_up(accept, |socket: u32| Ok(socket))
            .await
            .expect_err("the accept failed");
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    });
}
