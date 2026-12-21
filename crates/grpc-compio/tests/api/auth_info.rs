//! `AuthInfo::new`, as a custom handshaker reports its connections.

use grpc_compio::credentials::{AuthInfo, AuthType, SecurityLevel};

/// A new `AuthInfo` reports the type and level it was made with.
#[test]
fn a_new_auth_info_reports_what_it_was_made_with() {
    for (auth_type, level) in [
        (AuthType::Insecure, SecurityLevel::NoSecurity),
        (AuthType::Tls, SecurityLevel::PrivacyAndIntegrity),
        (AuthType::Local, SecurityLevel::IntegrityOnly),
        (AuthType::Alts, SecurityLevel::PrivacyAndIntegrity),
    ] {
        let info = AuthInfo::new(auth_type, level);
        assert_eq!(info.auth_type(), auth_type);
        assert_eq!(info.security_level(), level);
    }
    assert_eq!(
        AuthInfo::new(AuthType::Tls, SecurityLevel::PrivacyAndIntegrity),
        AuthInfo::TLS
    );
}
