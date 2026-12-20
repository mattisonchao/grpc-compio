//! A server restarts on the port it just served while that port still has
//! connections on it (established, or in TIME_WAIT), as Go and C++ servers
//! can: listeners set `SO_REUSEADDR`. On compio and on compio-sim.

use bytes::Bytes;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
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
/// it fails with `AddrInUse` without `SO_REUSEADDR`. Returns the port and
/// the connection's two ends, which keep it alive.
async fn port_with_a_live_connection() -> (std::net::SocketAddr, impl Sized) {
    use tokio::io::AsyncWriteExt;

    let old = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = old.local_addr().unwrap();
    let mut client = rt::TcpStream::connect(addr).await.unwrap();
    let (accepted, _) = old.accept().await.unwrap();
    client.write_all(b"hello").await.unwrap();
    client.flush().await.unwrap();
    drop(old);
    (addr, (client, accepted))
}

#[test]
fn a_server_binds_a_port_that_still_has_connections() {
    rt::test(|| async {
        for options in [
            ListenerOptions::new(),
            ListenerOptions::new().reuse_port(true),
        ] {
            let (addr, _connection) = port_with_a_live_connection().await;
            let listener = Listener::bind(addr, options)
                .await
                .expect("binding a port that still carries a connection");
            serve_one_call(listener).await;
        }
    });
}

/// The control for the test above: without `SO_REUSEADDR` the same bind
/// fails, as on Linux (compio-sim follows it from 0.3), so the listener's
/// option is what makes it work.
#[test]
fn a_port_that_still_has_connections_needs_reuseaddr() {
    rt::test(|| async {
        let (addr, _connection) = port_with_a_live_connection().await;
        let socket = compio::net::TcpSocket::new_v4().await.unwrap();
        let bound = socket.bind(addr).await;
        if cfg!(any(target_os = "linux", compio_sim)) {
            let err = bound.expect_err("bound without SO_REUSEADDR");
            assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse, "{err:?}");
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
        let again = crate::common::rebind(addr).await;
        serve_one_call(again).await;
    });
}

/// `serve_per_core` starts threads, so compio only.
#[cfg(not(compio_sim))]
#[test]
fn serving_per_core_binds_a_port_that_still_has_connections() {
    use grpc_compio::server::serve_per_core;

    let (addr, _connection) = rt::block_on(port_with_a_live_connection());
    let server = serve_per_core(2, addr, |_core| Server::builder().add_service(Okay))
        .expect("binding a port that still carries a connection, on every core");
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn per_core_servers_start_on_a_port_that_still_has_connections() {
    use grpc_compio::server::PerCoreServer;

    rt::test(|| async {
        let started = async {
            let (addr, _connection) = port_with_a_live_connection().await;
            let server = PerCoreServer::start(2, addr, |_core| Server::builder().add_service(Okay))
                .await
                .expect("binding a port that still carries a connection, on every core");
            server.shutdown();
            server.wait().await.unwrap();
        };
        #[cfg(not(compio_sim))]
        started.await;
        // On compio-sim the cores are the cores of a simulated process.
        #[cfg(compio_sim)]
        {
            let process = compio_sim::process::Builder::new("server").cores(2);
            crate::common::on_process(process, started).join().await;
        }
    });
}
