//! A DNS server reached over IPv6.

use hickory_proto::rr::rdata::A;

use super::*;

/// A server at an IPv6 address is asked from an IPv6 socket.
#[test]
fn a_server_over_ipv6_answers() {
    if std::net::UdpSocket::bind("[::1]:0").is_err() {
        eprintln!("no IPv6 loopback here: skipped");
        return;
    }
    rt::test(|| async {
        let socket = rt::UdpSocket::bind(SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0))
            .await
            .unwrap();
        let server = socket.local_addr().unwrap();
        let answering = rt::spawn(async move {
            let (packet, from) = socket.recv_from(512).await.unwrap();
            let query = Message::from_vec(&packet).unwrap();
            let name = query.queries[0].name().clone();
            let mut reply = Message::new(query.metadata.id, MessageType::Response, OpCode::Query);
            reply.add_answer(Record::from_rdata(
                name,
                60,
                RData::A(A(Ipv4Addr::new(10, 0, 0, 9))),
            ));
            socket.send_to(reply.to_vec().unwrap(), from).await.unwrap();
        });
        let found = query(&DnsConfig::server(server), "svc", RecordType::A)
            .await
            .unwrap();
        let ips: Vec<IpAddr> = found.iter().filter_map(|r| r.data.ip_addr()).collect();
        assert_eq!(ips, [IpAddr::from(Ipv4Addr::new(10, 0, 0, 9))]);
        answering.await.unwrap();
    });
}
