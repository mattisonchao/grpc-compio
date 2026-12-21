use super::*;

fn tls(error: Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

#[test]
fn results_of_failed_handshakes() {
    let cert = |e| result_of(&tls(Error::InvalidCertificate(e)));
    assert_eq!(cert(CertificateError::Expired), "CERTIFICATE_EXPIRED");
    assert_eq!(
        cert(CertificateError::NotValidYet),
        "CERTIFICATE_NOT_YET_VALID"
    );
    assert_eq!(cert(CertificateError::Revoked), "CERTIFICATE_REVOKED");
    assert_eq!(
        cert(CertificateError::UnknownIssuer),
        "CERTIFICATE_AUTHORITY_INVALID"
    );
    assert_eq!(
        cert(CertificateError::NotValidForName),
        "CERTIFICATE_HOSTNAME_MISMATCH"
    );
    assert_eq!(cert(CertificateError::BadEncoding), "CERTIFICATE_MALFORMED");
    assert_eq!(
        cert(CertificateError::BadSignature),
        "SIGNATURE_VERIFICATION_FAILED"
    );
    assert_eq!(cert(CertificateError::InvalidPurpose), VERIFICATION_FAILED);

    let alert = |a| result_of(&tls(Error::AlertReceived(a)));
    assert_eq!(alert(AlertDescription::BadCertificate), VERIFICATION_FAILED);
    assert_eq!(
        alert(AlertDescription::CertificateExpired),
        "CERTIFICATE_EXPIRED"
    );
    assert_eq!(
        alert(AlertDescription::CertificateRevoked),
        "CERTIFICATE_REVOKED"
    );
    assert_eq!(
        alert(AlertDescription::UnknownCA),
        "CERTIFICATE_AUTHORITY_INVALID"
    );
    assert_eq!(
        alert(AlertDescription::ProtocolVersion),
        "PROTOCOL_VERSION_UNSUPPORTED"
    );
    assert_eq!(
        alert(AlertDescription::InappropriateFallback),
        "INAPPROPRIATE_FALLBACK"
    );
    assert_eq!(
        alert(AlertDescription::NoApplicationProtocol),
        "NO_APPLICATION_PROTOCOL"
    );
    assert_eq!(alert(AlertDescription::DecryptError), "DECRYPTION_FAILED");
    assert_eq!(
        alert(AlertDescription::UnexpectedMessage),
        "UNEXPECTED_MESSAGE"
    );
    assert_eq!(alert(AlertDescription::HandshakeFailure), UNKNOWN);

    let peer = |p| result_of(&tls(Error::PeerIncompatible(p)));
    assert_eq!(
        peer(PeerIncompatible::NoCipherSuitesInCommon),
        "CIPHER_SUITE_MISMATCH"
    );
    assert_eq!(
        peer(PeerIncompatible::NoKxGroupsInCommon),
        "KEY_EXCHANGE_FAILURE"
    );
    assert_eq!(
        peer(PeerIncompatible::Tls12NotOffered),
        "PROTOCOL_VERSION_UNSUPPORTED"
    );
    assert_eq!(peer(PeerIncompatible::NullCompressionRequired), UNKNOWN);

    assert_eq!(result_of(&tls(Error::DecryptError)), "DECRYPTION_FAILED");
    assert_eq!(
        result_of(&tls(Error::NoApplicationProtocol)),
        "NO_APPLICATION_PROTOCOL"
    );
    assert_eq!(
        result_of(&tls(Error::NoCertificatesPresented)),
        VERIFICATION_FAILED
    );
    assert_eq!(result_of(&tls(Error::HandshakeNotComplete)), UNKNOWN);
    let unexpected = Error::InappropriateMessage {
        expect_types: Vec::new(),
        got_type: rustls::ContentType::Alert,
    };
    assert_eq!(result_of(&tls(unexpected)), "UNEXPECTED_MESSAGE");

    let io = |kind| result_of(&io::Error::from(kind));
    assert_eq!(io(io::ErrorKind::UnexpectedEof), "PEER_CONNECTION_CLOSED");
    assert_eq!(io(io::ErrorKind::ConnectionReset), "PEER_CONNECTION_CLOSED");
    assert_eq!(io(io::ErrorKind::TimedOut), HANDSHAKE_TIMEOUT);
    assert_eq!(io(io::ErrorKind::PermissionDenied), UNKNOWN);
    let alpn = io::Error::new(io::ErrorKind::InvalidData, MISSING_ALPN);
    assert_eq!(result_of(&alpn), "NO_APPLICATION_PROTOCOL");
}

#[test]
fn resumptions() {
    assert_eq!(
        resumption(Some(HandshakeKind::Resumed)),
        "RESUMED_HANDSHAKE"
    );
    assert_eq!(resumption(Some(HandshakeKind::Full)), "FULL_HANDSHAKE");
    assert_eq!(resumption(None), "FULL_HANDSHAKE");
}
