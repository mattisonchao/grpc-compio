use std::os::fd::AsFd;

use super::*;

#[test]
fn reads_a_connected_socket() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut server, _) = listener.accept().unwrap();
    std::io::Write::write_all(&mut &client, b"hello").unwrap();
    let mut got = [0; 5];
    std::io::Read::read_exact(&mut server, &mut got).unwrap();
    let info = tcp_info(client.as_fd()).unwrap();
    // A kernel from this decade fills every field read.
    assert!(info.bytes_sent.unwrap() >= 5, "{info:?}");
    assert!(info.data_segs_out.unwrap() >= 1);
    assert!(info.min_rtt.is_some());
    assert!(info.dsack_dups.is_some());
    assert_eq!(info.bytes_retrans, Some(0));
    // Not a TCP socket.
    let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    assert!(tcp_info(udp.as_fd()).is_err());
}

#[test]
fn an_older_kernel_fills_fewer_fields() {
    let raw = RawTcpInfo {
        tcpi_retransmits: 2,
        tcpi_total_retrans: 7,
        tcpi_min_rtt: 1500,
        tcpi_data_segs_out: 9,
        tcpi_delivery_rate: 4096,
        tcpi_bytes_sent: 100,
        tcpi_bytes_retrans: 10,
        tcpi_dsack_dups: 1,
        ..RawTcpInfo::default()
    };
    let all = decode(&raw, size_of::<RawTcpInfo>());
    assert_eq!(all.min_rtt, Some(Duration::from_micros(1500)));
    assert_eq!(all.delivery_rate, Some(4096));
    assert_eq!(
        (all.retransmits, all.total_retrans, all.dsack_dups),
        (2, 7, Some(1))
    );
    // Up to tcpi_data_segs_out (Linux 4.6).
    let old = decode(&raw, offset_of!(RawTcpInfo, tcpi_delivery_rate));
    assert_eq!(old.data_segs_out, Some(9));
    assert_eq!(
        (
            old.delivery_rate,
            old.bytes_sent,
            old.bytes_retrans,
            old.dsack_dups
        ),
        (None, None, None, None)
    );
    // An application-limited rate isn't reported.
    let limited = RawTcpInfo {
        tcpi_bitfields: [0, 1],
        tcpi_delivery_rate: 4096,
        ..RawTcpInfo::default()
    };
    assert_eq!(
        decode(&limited, size_of::<RawTcpInfo>()).delivery_rate,
        None
    );
}
