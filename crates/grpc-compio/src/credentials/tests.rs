use super::*;

#[test]
fn levels_are_ordered_weakest_first() {
    assert!(SecurityLevel::NoSecurity < SecurityLevel::IntegrityOnly);
    assert!(SecurityLevel::IntegrityOnly < SecurityLevel::PrivacyAndIntegrity);
    assert_eq!(AuthInfo::default(), AuthInfo::INSECURE);
}

#[test]
fn local_tcp_is_not_private() {
    assert_eq!(
        AuthInfo::local(true).security_level(),
        SecurityLevel::NoSecurity
    );
    assert_eq!(
        AuthInfo::local(false).security_level(),
        SecurityLevel::PrivacyAndIntegrity
    );
    assert_eq!(AuthInfo::local(false).auth_type(), AuthType::Local);
    assert_eq!(AuthInfo::TLS.auth_type(), AuthType::Tls);
}
