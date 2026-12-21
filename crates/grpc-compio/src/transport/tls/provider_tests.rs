use rustls::NamedGroup;
use rustls::{ClientConnection, ServerConnection};

use super::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

/// Two grpc-compio peers' key exchange group, from a handshake in
/// memory.
fn negotiated_group() -> NamedGroup {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let server = ServerTlsConfig::new()
        .identity(Identity::from_pem(cert.pem(), signing_key.serialize_pem()))
        .build()
        .unwrap();
    let client = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(cert.pem()))
        .build("localhost")
        .unwrap();
    let mut server = ServerConnection::new(server.source.current()).unwrap();
    let mut client =
        ClientConnection::new(client.source.current(), client.server_name.clone()).unwrap();
    while client.is_handshaking() || server.is_handshaking() {
        let mut bytes = Vec::new();
        client.write_tls(&mut bytes).unwrap();
        server.read_tls(&mut bytes.as_slice()).unwrap();
        server.process_new_packets().unwrap();
        bytes.clear();
        server.write_tls(&mut bytes).unwrap();
        client.read_tls(&mut bytes.as_slice()).unwrap();
        client.process_new_packets().unwrap();
    }
    let group = client.negotiated_key_exchange_group().unwrap().name();
    assert_eq!(
        server.negotiated_key_exchange_group().unwrap().name(),
        group
    );
    group
}

#[test]
#[cfg(feature = "tls-aws-lc")]
fn aws_lc_negotiates_post_quantum_hybrid() {
    assert_eq!(negotiated_group(), NamedGroup::X25519MLKEM768);
}

#[test]
#[cfg(not(feature = "tls-aws-lc"))]
fn ring_has_no_post_quantum_group() {
    assert_ne!(negotiated_group(), NamedGroup::X25519MLKEM768);
}
