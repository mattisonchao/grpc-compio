//! Port 0 for per-core servers (#195): every core binds one port no other
//! socket held, and a port lost before every core bound it is tried again
//! with another. The lost port is made deterministic here: the probe hands
//! out a port a plain listener holds, as another process would.

use std::cell::Cell;
use std::collections::HashSet;

use super::*;
use crate::server::{Call, NamedService, Server, Service};

const ANY: &str = "127.0.0.1:0";

/// A port another socket holds while the returned listener lives.
fn taken() -> (std::net::TcpListener, u16) {
    let listener = std::net::TcpListener::bind(ANY).unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

/// Hands out `ports` in turn, counting the calls.
fn probe_of(ports: Vec<u16>, calls: &Cell<usize>) -> impl FnMut() -> io::Result<u16> + '_ {
    let mut ports = ports.into_iter();
    move || {
        calls.set(calls.get() + 1);
        Ok(ports.next().expect("no more ports"))
    }
}

#[test]
fn the_cores_retry_a_port_another_socket_took() {
    let (_held, lost) = taken();
    let free = free_tcp_port(ANY.parse().unwrap()).unwrap();
    let calls = Cell::new(0);
    let mut probe = probe_of(vec![lost, free], &calls);
    let sockets = reuse_port_sockets_probing(ANY.parse().unwrap(), 3, &mut probe).unwrap();
    assert_eq!(calls.get(), 2);
    assert_eq!(sockets.len(), 3);
    for socket in &sockets {
        assert_eq!(socket.local_addr().unwrap().port(), free);
    }
}

#[test]
fn the_cores_give_up_after_their_tries() {
    let (_held, lost) = taken();
    let calls = Cell::new(0);
    let mut probe = probe_of(vec![lost; PORT_TRIES], &calls);
    let error = reuse_port_sockets_probing(ANY.parse().unwrap(), 2, &mut probe).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(calls.get(), PORT_TRIES);
}

#[test]
fn a_probe_that_fails_is_the_error() {
    let mut probe = || Err(io::Error::other("no port"));
    let error = reuse_port_sockets_probing(ANY.parse().unwrap(), 2, &mut probe).unwrap_err();
    assert_eq!(error.to_string(), "no port");
}

/// The kernel's own pick for a reuseport socket can be a port another
/// reuseport group holds; the probed port never is.
#[cfg(unix)]
#[test]
fn port_0_never_joins_another_reuseport_group() {
    let any: SocketAddr = ANY.parse().unwrap();
    let held: Vec<_> = (0..200).map(|_| reuse_port_socket(any).unwrap()).collect();
    let held_ports: HashSet<u16> = held
        .iter()
        .map(|socket| socket.local_addr().unwrap().port())
        .collect();
    let mut servers = Vec::new();
    for _ in 0..100 {
        let sockets = reuse_port_sockets(any, 2).unwrap();
        let port = sockets[0].local_addr().unwrap().port();
        assert!(!held_ports.contains(&port), "port {port} has another group");
        servers.push(sockets);
    }
}

/// Answers every call OK.
struct Okay;

impl NamedService for Okay {
    const NAME: &'static str = "test.Okay";
}

impl Service for Okay {
    async fn call(&self, _call: Call) -> crate::Status {
        crate::Status::ok("")
    }
}

/// `PerCore::start` tries another port when its cores lost the first,
/// stopping the cores of the failed try, and serves on the new one.
#[test]
fn started_cores_retry_a_port_another_socket_took() {
    crate::rt::test(|| async {
        let (_held, lost) = taken();
        let free = free_tcp_port(ANY.parse().unwrap()).unwrap();
        let calls = Cell::new(0);
        let mut probe = probe_of(vec![lost, free], &calls);
        let factory = Arc::new(|_core: Core| Server::builder().add_service(Okay));
        let server = PerCore::new(2)
            .start_probing(ANY.parse().unwrap(), factory, &mut probe)
            .await
            .unwrap();
        assert_eq!(calls.get(), 2);
        assert_eq!(server.local_addr().unwrap().port(), free);
        server.shutdown();
        server.wait().await.unwrap();
    });
}
