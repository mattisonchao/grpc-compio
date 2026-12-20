use super::*;

/// With port 0, `serve_per_core_http3` takes a port no UDP socket holds:
/// the kernel's TCP pick ignores UDP, and the UDP sockets would join a
/// reuseport group already on the port.
///
/// Not under compio-sim: there `per_core_http3_first_socket` skips the probe
/// until compio-sim#31 is fixed.
#[cfg(all(unix, not(compio_sim)))]
#[test]
fn a_per_core_http3_port_is_free_for_udp() {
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
        let listener = per_core_http3_first_socket(any).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(!held_ports.contains(&port), "port {port} has a UDP group");
        listeners.push(listener);
    }
}

#[test]
fn an_explicit_per_core_http3_port_is_kept() {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let listener = per_core_http3_first_socket(addr).unwrap();
    assert_eq!(listener.local_addr().unwrap(), addr);
}
