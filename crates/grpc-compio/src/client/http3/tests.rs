use super::*;

use crate::transport::{Certificate, ClientTlsConfig};

/// The first datagram a dial to `steer` sends, read by a plain UDP socket
/// standing in for the server (it never answers, so the dial times out).
fn first_initial(steer: Option<CoreId>) -> Vec<u8> {
    let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    server
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let reader = std::thread::spawn(move || {
        let mut buf = vec![0u8; 2048];
        let (n, _) = server.recv_from(&mut buf).expect("the client's Initial");
        buf.truncate(n);
        buf
    });
    let rcgen::CertifiedKey { cert, .. } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(true)
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem())))
        .unwrap();
    rt::block_on(async {
        let dial = connect(&endpoint, Some(addr), None, steer);
        let _ = rt::timeout(Duration::from_millis(300), dial).await;
    });
    reader.join().unwrap()
}

#[test]
fn a_steered_dial_names_its_core_in_the_first_initial() {
    for core in [0, 2, 513] {
        let datagram = first_initial(Some(CoreId::new(core)));
        assert_eq!(cid::select(&datagram), core, "{:02x?}", &datagram[..16]);
    }
}

#[test]
fn an_unsteered_dial_names_no_core() {
    let datagram = first_initial(None);
    // quinn picks a random 20-byte ID: not our length, so no core.
    assert_ne!(datagram[5] as usize, cid::CID_LEN);
    assert_eq!(cid::select(&datagram), cid::NO_CORE);
}

#[test]
fn cores_past_the_layout_are_not_steered() {
    let datagram = first_initial(Some(CoreId::new(70_000)));
    assert_eq!(cid::select(&datagram), cid::NO_CORE);
}
