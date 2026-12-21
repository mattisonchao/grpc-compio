//! Dials that fail before QUIC starts: a name that doesn't resolve, and a
//! local address the host doesn't have.

use super::*;

use crate::transport::{Certificate, ClientTlsConfig};

/// An HTTP/3 endpoint for `uri`, trusting a throwaway certificate.
fn endpoint(uri: &str) -> Endpoint {
    let rcgen::CertifiedKey { cert, .. } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    Endpoint::from_shared(uri.to_owned())
        .unwrap()
        .http3(true)
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem())))
        .unwrap()
}

/// With no addresses given, the dial resolves the endpoint's name; one that
/// doesn't resolve fails the dial `Unavailable`, naming the resolve.
#[test]
fn a_name_that_does_not_resolve_fails_the_dial() {
    rt::test(|| async {
        let endpoint = endpoint("https://no-such-host.invalid:443");
        let error = match connect(&endpoint, &[], None, None).await {
            Ok(_) => panic!("dialed a name that doesn't resolve"),
            Err(error) => error,
        };
        assert_eq!(error.code(), Code::Unavailable);
        assert!(error.message().contains("resolve"), "{error:?}");
    });
}

/// A local address the host doesn't have: the UDP socket can't bind, and
/// the dial fails `Unavailable`, naming the address it dialed.
#[test]
fn a_local_address_the_host_lacks_fails_the_dial() {
    rt::test(|| async {
        let peer: SocketAddr = "127.0.0.1:9".parse().unwrap();
        // TEST-NET-3 (RFC 5737): no host has it.
        let local: std::net::IpAddr = "203.0.113.7".parse().unwrap();
        let endpoint = endpoint(&format!("https://{peer}")).local_address(local);
        let error = match connect(&endpoint, &[peer], None, None).await {
            Ok(_) => panic!("bound a local address the host lacks"),
            Err(error) => error,
        };
        assert_eq!(error.code(), Code::Unavailable);
        assert!(error.message().contains("127.0.0.1:9"), "{error:?}");
    });
}
