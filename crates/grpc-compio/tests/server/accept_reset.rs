//! A connection the client resets before the server accepts it is dropped,
//! and the server goes on serving: one bad connection never ends `serve`.
//! On Linux the reset connection is still handed to `accept`, and asking it
//! for its peer then fails with `ENOTCONN`.

use std::time::Duration;

use bytes::Bytes;
use grpc_compio::server::{Call, Listener, ListenerOptions, NamedService, Server, Service};
use grpc_compio::{Code, Status, rt};

use crate::common::{Trigger, call, connect, request};

/// Answers every call with OK.
struct Okay;

impl NamedService for Okay {
    const NAME: &'static str = "test.Okay";
}

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

/// Connects to `addr` and resets the connection at once (`SO_LINGER` 0),
/// so it waits in the listener's backlog already reset.
fn connect_and_reset(addr: std::net::SocketAddr) {
    let stream = std::net::TcpStream::connect(addr).expect("connects to the backlog");
    socket2::SockRef::from(&stream)
        .set_linger(Some(Duration::ZERO))
        .expect("SO_LINGER");
    drop(stream);
}

#[test]
fn a_connection_reset_before_it_is_accepted_does_not_stop_the_server() {
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        // Before the server accepts anything: the reset connections are the
        // first ones it takes.
        for _ in 0..3 {
            connect_and_reset(addr);
        }
        let stop = Trigger::default();
        let mut builder = Server::builder();
        let serving = rt::spawn(
            builder
                .add_service(Okay)
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let answered = rt::timeout(Duration::from_secs(10), async {
            let mut h2 = connect(addr).await;
            call(&mut h2, request("/test.Okay/Call", &[]), Bytes::new()).await
        })
        .await
        .expect("the server still answers");
        assert_eq!(answered.code(), Code::Ok);
        stop.fire();
        serving
            .await
            .unwrap()
            .expect("the server stops only when told to");
    });
}
