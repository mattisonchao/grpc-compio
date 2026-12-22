use std::sync::atomic::Ordering;
use std::task::Waker;

use super::*;

/// With port 0, an HTTP/3 `PerSlot` server takes a port no UDP socket holds:
/// the kernel's TCP pick ignores UDP, and the UDP sockets would join a
/// reuseport group already on the port.
#[cfg(unix)]
#[test]
fn a_per_slot_http3_port_is_free_for_udp() {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    // Other servers' UDP groups, on ports the kernel picked.
    let held: Vec<_> = (0..500)
        .map(|_| crate::transport::http3::reuseport::bind(any, 1).unwrap())
        .collect();
    let held_ports: std::collections::HashSet<u16> = held
        .iter()
        .map(|group| group[0].local_addr().unwrap().port())
        .collect();
    let mut listeners = Vec::new();
    for _ in 0..300 {
        let listener = per_slot_http3_first_socket(any).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(!held_ports.contains(&port), "port {port} has a UDP group");
        listeners.push(listener);
    }
}

#[test]
fn an_explicit_per_slot_http3_port_is_kept() {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let listener = per_slot_http3_first_socket(addr).unwrap();
    assert_eq!(listener.local_addr().unwrap(), addr);
}

/// Counts the wakes of a waker.
struct Wakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Slots that never start count as stopped: the last of them wakes whoever
/// waits for the server.
#[test]
fn abandoned_slots_count_as_stopped() {
    let finished = Finished::new(3);
    let wakes = Arc::new(Wakes(std::sync::atomic::AtomicUsize::new(0)));
    let waker = Waker::from(wakes.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(finished.poll_done(&mut cx).is_pending());
    finished.abandon(1);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 0, "two still run");
    finished.abandon(2);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert!(finished.poll_done(&mut cx).is_ready());
    assert!(finished.take_result().is_ok());
}

/// The first error a slot ends with is the server's; a slot dropped without
/// a result counts as one that panicked.
#[test]
fn the_first_slot_error_is_kept() {
    let finished = Arc::new(Finished::new(3));
    drop(Done::new(&finished));
    Done::new(&finished).record(Err(Error::Io(io::Error::other("second"))));
    Done::new(&finished).record(Ok(()));
    let error = finished.take_result().expect_err("a slot failed");
    assert!(
        error.to_string().contains("a server slot panicked"),
        "{error}"
    );
    assert!(finished.take_result().is_ok(), "taken once");
}
