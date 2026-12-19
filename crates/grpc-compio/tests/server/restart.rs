//! A server restarts on the port it just served while that port still has
//! connections on it (established, or in TIME_WAIT), as Go and C++ servers
//! can: listeners set `SO_REUSEADDR`. On compio only: the simulated network
//! has no socket options.
#![cfg(not(grpc_compio_sim))]

use std::io::Write;
use std::net::{TcpListener, TcpStream};

use bytes::Bytes;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::transport::{Listener, ListenerOptions, Server, serve_per_core};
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

/// Serves on `listener` until one call has been answered, then shuts down.
async fn serve_one_call(listener: Listener) {
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut builder = Server::builder();
    let router = builder.add_service(Okay);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    let mut h2 = connect(addr).await;
    let answer = call(&mut h2, request("/test.Okay/Call", &[]), Bytes::new()).await;
    assert_eq!(answer.code(), Code::Ok);
    stop.fire();
    serving.await.unwrap().unwrap();
}

/// A port whose listener is gone but which still carries a live connection,
/// as after a server process exits with connections not yet closed. Binding
/// it fails with `AddrInUse` without `SO_REUSEADDR`.
fn port_with_a_live_connection() -> (std::net::SocketAddr, TcpStream, TcpStream) {
    let old = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = old.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).unwrap();
    let (accepted, _) = old.accept().unwrap();
    client.write_all(b"hello").unwrap();
    drop(old);
    (addr, client, accepted)
}

#[test]
fn a_server_binds_a_port_that_still_has_connections() {
    rt::test(|| async {
        for options in [
            ListenerOptions::new(),
            ListenerOptions::new().reuse_port(true),
        ] {
            let (addr, _client, _accepted) = port_with_a_live_connection();
            let listener = Listener::bind(addr, options)
                .await
                .expect("binding a port that still carries a connection");
            serve_one_call(listener).await;
        }
    });
}

#[test]
fn a_server_restarts_on_its_port_right_after_serving() {
    rt::test(|| async {
        let first = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = first.local_addr().unwrap();
        serve_one_call(first).await;
        let again = Listener::bind(addr, ListenerOptions::new()).await.unwrap();
        serve_one_call(again).await;
    });
}

#[test]
fn serving_per_core_binds_a_port_that_still_has_connections() {
    let (addr, _client, _accepted) = port_with_a_live_connection();
    let server = serve_per_core(2, addr, |_core| Server::builder().add_service(Okay))
        .expect("binding a port that still carries a connection, on every core");
    server.shutdown();
    server.join().unwrap();
}
