//! What a TLS handshake reports to metrics (gRFC A118): its result, as one
//! of the gRFC's result strings, and whether it was resumed.

use std::io;

use rustls::{AlertDescription, CertificateError, Error, HandshakeKind, PeerIncompatible};

use super::MISSING_ALPN;

/// The result of a handshake that succeeded.
pub(crate) const SUCCESS: &str = "SUCCESS";
/// The result of a handshake that ran out of time.
pub(crate) const HANDSHAKE_TIMEOUT: &str = "HANDSHAKE_TIMEOUT";
const UNKNOWN: &str = "UNKNOWN_FAILURE";
const VERIFICATION_FAILED: &str = "CERTIFICATE_VERIFICATION_FAILED";

/// The `grpc.tls.handshake.result` of a handshake that failed with `error`.
pub(crate) fn result_of(error: &io::Error) -> &'static str {
    let inner = error.get_ref();
    if let Some(error) = inner.and_then(|e| e.downcast_ref::<Error>()) {
        return rustls_result(error);
    }
    if inner.is_some_and(|e| e.to_string() == MISSING_ALPN) {
        return "NO_APPLICATION_PROTOCOL";
    }
    match error.kind() {
        io::ErrorKind::UnexpectedEof
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::BrokenPipe => "PEER_CONNECTION_CLOSED",
        io::ErrorKind::TimedOut => HANDSHAKE_TIMEOUT,
        _ => UNKNOWN,
    }
}

fn rustls_result(error: &Error) -> &'static str {
    match error {
        Error::InvalidCertificate(error) => certificate_result(error),
        Error::AlertReceived(alert) => alert_result(*alert),
        Error::PeerIncompatible(why) => match why {
            PeerIncompatible::NoCipherSuitesInCommon => "CIPHER_SUITE_MISMATCH",
            PeerIncompatible::NoKxGroupsInCommon => "KEY_EXCHANGE_FAILURE",
            PeerIncompatible::ServerDoesNotSupportTls12Or13
            | PeerIncompatible::ServerTlsVersionIsDisabledByOurConfig
            | PeerIncompatible::SupportedVersionsExtensionRequired
            | PeerIncompatible::Tls12NotOffered
            | PeerIncompatible::Tls12NotOfferedOrEnabled => "PROTOCOL_VERSION_UNSUPPORTED",
            _ => UNKNOWN,
        },
        Error::InappropriateMessage { .. }
        | Error::InappropriateHandshakeMessage { .. }
        | Error::InvalidMessage(_) => "UNEXPECTED_MESSAGE",
        Error::DecryptError => "DECRYPTION_FAILED",
        Error::NoApplicationProtocol => "NO_APPLICATION_PROTOCOL",
        Error::NoCertificatesPresented => VERIFICATION_FAILED,
        _ => UNKNOWN,
    }
}

fn certificate_result(error: &CertificateError) -> &'static str {
    match error {
        CertificateError::Expired | CertificateError::ExpiredContext { .. } => {
            "CERTIFICATE_EXPIRED"
        }
        CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
            "CERTIFICATE_NOT_YET_VALID"
        }
        CertificateError::Revoked => "CERTIFICATE_REVOKED",
        CertificateError::UnknownIssuer => "CERTIFICATE_AUTHORITY_INVALID",
        CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
            "CERTIFICATE_HOSTNAME_MISMATCH"
        }
        CertificateError::BadEncoding => "CERTIFICATE_MALFORMED",
        CertificateError::BadSignature => "SIGNATURE_VERIFICATION_FAILED",
        _ => VERIFICATION_FAILED,
    }
}

/// The result of a handshake the peer ended with `alert`.
fn alert_result(alert: AlertDescription) -> &'static str {
    match alert {
        AlertDescription::BadCertificate
        | AlertDescription::CertificateUnknown
        | AlertDescription::UnsupportedCertificate
        | AlertDescription::CertificateRequired => VERIFICATION_FAILED,
        AlertDescription::CertificateExpired => "CERTIFICATE_EXPIRED",
        AlertDescription::CertificateRevoked => "CERTIFICATE_REVOKED",
        AlertDescription::UnknownCA => "CERTIFICATE_AUTHORITY_INVALID",
        AlertDescription::ProtocolVersion => "PROTOCOL_VERSION_UNSUPPORTED",
        AlertDescription::InappropriateFallback => "INAPPROPRIATE_FALLBACK",
        AlertDescription::NoApplicationProtocol => "NO_APPLICATION_PROTOCOL",
        AlertDescription::DecryptError | AlertDescription::BadRecordMac => "DECRYPTION_FAILED",
        AlertDescription::UnexpectedMessage => "UNEXPECTED_MESSAGE",
        _ => UNKNOWN,
    }
}

/// The `grpc.tls.handshake.resumed` of a session that `kind` describes:
/// `RESUMED_HANDSHAKE` or `FULL_HANDSHAKE`.
pub(crate) fn resumption(kind: Option<HandshakeKind>) -> &'static str {
    match kind {
        Some(HandshakeKind::Resumed) => "RESUMED_HANDSHAKE",
        _ => "FULL_HANDSHAKE",
    }
}

#[cfg(test)]
mod tests;
