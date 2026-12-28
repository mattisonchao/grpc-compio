//! A server restarts on the port it just served while that port still has
//! connections on it (established, or in TIME_WAIT), as Go and C++ servers
//! can: listeners set `SO_REUSEADDR`.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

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
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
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
/// fails on Linux, so the listener's option is what makes it work.
#[test]
fn a_port_that_still_has_connections_needs_reuseaddr() {
    rt::test(|| async {
        let (addr, _connection) = port_with_a_live_connection().await;
        let socket = compio::net::TcpSocket::new_v4().await.unwrap();
        let bound = socket.bind(addr).await;
        if cfg!(target_os = "linux") {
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

#[test]
fn slots_bind_a_port_that_still_has_connections() {
    use grpc_compio::server::Slots;

    rt::test(|| async {
        let (addr, _connection) = port_with_a_live_connection().await;
        let handle = Slots::new("api", 2)
            .add_server(move |_slot| Server::builder().listen(addr).add_service(Okay))
            .serve();
        let ready = handle.ready().await;
        ready.expect("binding a port that still carries a connection, on every slot");
        crate::common::stop_slots(handle).await;
    });
}

/// The port the child process of
/// `slots_start_at_once_where_a_killed_process_served` serves on.
const CHILD_PORT: &str = "GRPC_COMPIO_TEST_KILLED_SLOTS_PORT";

/// Slots serving `addr`, with two slots, as a server process would.
fn slots_on(addr: SocketAddr) -> grpc_compio::server::SlotsHandle {
    grpc_compio::server::Slots::new("api", 2)
        .add_server(move |_slot| Server::builder().listen(addr).add_service(Okay))
        .serve()
}

/// A port no other test gets from the system: below the ephemeral range
/// (from 32768 on Linux by default, 49152 on macOS; some hosts lower it,
/// to 15000 say), from which port 0 and outgoing connections take theirs.
/// Free when it was checked.
fn unassigned_port() -> SocketAddr {
    let first = 10_000 + u16::try_from(std::process::id() % 4_000).unwrap();
    (first..15_000)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|addr| std::net::TcpListener::bind(addr).is_ok())
        .expect("a free port below the ephemeral range")
}

/// A server process killed and started again at once on its port. The
/// dead process's listening sockets close a moment after its death (the
/// kernel tears its io_uring ring down asynchronously); the new slots wait
/// for that instead of failing to start.
#[cfg(unix)]
#[test]
fn slots_start_at_once_where_a_killed_process_served() {
    let addr = unassigned_port();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "restart::child_serving_slots",
            "--test-threads=1",
        ])
        .env(CHILD_PORT, addr.port().to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while std::net::TcpStream::connect(addr).is_err() {
        assert!(child.try_wait().unwrap().is_none(), "the child ended");
        assert!(Instant::now() < deadline, "the child never served");
        std::thread::sleep(Duration::from_millis(5));
    }
    // SIGKILL, then at once, as a supervisor restarts a crashed server.
    child.kill().unwrap();
    child.wait().unwrap();
    rt::block_on(async {
        let handle = slots_on(addr);
        let ready = handle.ready().await;
        ready.expect("slots start where a killed process served");
        crate::common::stop_slots(handle).await;
    });
}

/// Run in a child process by
/// `slots_start_at_once_where_a_killed_process_served`: serves on slots
/// until it is killed.
#[test]
#[ignore = "run by slots_start_at_once_where_a_killed_process_served"]
fn child_serving_slots() {
    let port = std::env::var(CHILD_PORT).expect("run by the parent test");
    let addr = SocketAddr::from(([127, 0, 0, 1], port.parse::<u16>().unwrap()));
    rt::block_on(async {
        let handle = slots_on(addr);
        handle.ready().await.unwrap();
        std::future::pending::<()>().await;
    });
}
