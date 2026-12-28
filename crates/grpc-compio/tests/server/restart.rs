//! A server restarts on the port it just served while that port still has
//! connections on it (established, or in TIME_WAIT), as Go and C++ servers
//! can: listeners set `SO_REUSEADDR`. And right after the process that
//! served it was killed, while the dead process's sockets close.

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

/// The port a child process of the tests below serves on.
const CHILD_PORT: &str = "GRPC_COMPIO_TEST_KILLED_SERVER_PORT";

/// The address a child process serves on, from its parent.
fn child_addr() -> SocketAddr {
    let port = std::env::var(CHILD_PORT).expect("run by a parent test");
    SocketAddr::from(([127, 0, 0, 1], port.parse::<u16>().unwrap()))
}

/// Runs this binary's ignored test `child` in a child process serving on
/// `addr`, and kills it with SIGKILL once it has answered a call (so its
/// accept loop runs, an accept in flight), as a crash would. Returns once
/// the child is reaped.
fn kill_a_child_serving(child: &str, addr: SocketAddr) {
    let mut process = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", child, "--test-threads=1"])
        .env(CHILD_PORT, addr.port().to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while std::net::TcpStream::connect(addr).is_err() {
        assert!(process.try_wait().unwrap().is_none(), "{child} ended");
        assert!(Instant::now() < deadline, "{child} never served");
        std::thread::sleep(Duration::from_millis(5));
    }
    rt::block_on(async {
        let mut h2 = connect(addr).await;
        let answer = call(&mut h2, request("/test.Okay/Call", &[]), Bytes::new()).await;
        assert_eq!(answer.code(), Code::Ok, "{child} answers");
    });
    process.kill().unwrap();
    process.wait().unwrap();
}

/// Slots serving `addr`, with two slots, as a server process would.
fn slots_on(addr: SocketAddr) -> grpc_compio::server::SlotsHandle {
    grpc_compio::server::Slots::new("api", 2)
        .add_server(move |_slot| Server::builder().listen(addr).add_service(Okay))
        .serve()
}

/// A server process killed and started again at once on its port. The
/// dead process's listening sockets close a moment after its death (the
/// kernel tears its io_uring ring down asynchronously); the new slots wait
/// for that instead of failing to start.
#[cfg(unix)]
#[test]
fn slots_start_at_once_where_a_killed_process_served() {
    let addr = crate::common::unassigned_addr();
    kill_a_child_serving("restart::child_serving_slots", addr);
    rt::block_on(async {
        let handle = slots_on(addr);
        let ready = handle.ready().await;
        ready.expect("slots start where a killed process served");
        crate::common::stop_slots(handle).await;
    });
}

/// The same for a server without slots (#278): its bind waits for the
/// port.
#[cfg(unix)]
#[test]
fn a_server_starts_at_once_where_a_killed_process_served() {
    use futures_util::future::{Either, select};

    let addr = crate::common::unassigned_addr();
    kill_a_child_serving("restart::child_serving_alone", addr);
    rt::block_on(async {
        let stop = Trigger::default();
        let router = Server::builder().listen(addr).add_service(Okay);
        let mut serving =
            std::pin::pin!(rt::spawn(router.serve_with_shutdown(stop.clone().wait())));
        let serves = std::pin::pin!(async {
            while rt::TcpStream::connect(addr).await.is_err() {
                rt::sleep(Duration::from_millis(5)).await;
            }
        });
        if let Either::Left((ended, _)) = select(serving.as_mut(), serves).await {
            panic!("the server ended instead of serving where a killed process served: {ended:?}");
        }
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// Run in a child process by
/// `slots_start_at_once_where_a_killed_process_served`: serves on slots
/// until it is killed.
#[test]
#[ignore = "run by slots_start_at_once_where_a_killed_process_served"]
fn child_serving_slots() {
    let addr = child_addr();
    rt::block_on(async {
        let handle = slots_on(addr);
        handle.ready().await.unwrap();
        std::future::pending::<()>().await;
    });
}

/// Run in a child process by
/// `a_server_starts_at_once_where_a_killed_process_served`: serves until it
/// is killed.
#[test]
#[ignore = "run by a_server_starts_at_once_where_a_killed_process_served"]
fn child_serving_alone() {
    let addr = child_addr();
    rt::block_on(async {
        let served = Server::builder()
            .listen(addr)
            .add_service(Okay)
            .serve()
            .await;
        panic!("served until killed, not {served:?}");
    });
}
