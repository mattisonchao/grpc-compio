//! A DNS server reached over IPv6.

use super::*;

#[path = "../../../../tests/common/dns.rs"]
#[allow(dead_code)]
mod fake;

use fake::FakeDns;

/// A server at an IPv6 address is asked from an IPv6 socket.
#[test]
fn a_server_over_ipv6_answers() {
    if std::net::UdpSocket::bind("[::1]:0").is_err() {
        eprintln!("no IPv6 loopback here: skipped");
        return;
    }
    rt::test(|| async {
        let dns = FakeDns::start_on(SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0)).await;
        dns.ip("svc", Ipv4Addr::new(10, 0, 0, 9));
        let found = query(&DnsConfig::server(dns.addr()), "svc", RecordType::A)
            .await
            .unwrap();
        let ips: Vec<IpAddr> = found.iter().filter_map(|r| r.data.ip_addr()).collect();
        assert_eq!(ips, [IpAddr::from(Ipv4Addr::new(10, 0, 0, 9))]);
    });
}
