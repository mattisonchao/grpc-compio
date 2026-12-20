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

#[test]
fn alts_is_private_and_others_say_what_they_give() {
    assert_eq!(AuthInfo::ALTS.auth_type(), AuthType::Alts);
    assert_eq!(
        AuthInfo::ALTS.security_level(),
        SecurityLevel::PrivacyAndIntegrity
    );
    const SIGNED: AuthInfo = AuthInfo::new(AuthType::Alts, SecurityLevel::IntegrityOnly);
    assert_eq!(SIGNED.auth_type(), AuthType::Alts);
    assert_eq!(SIGNED.security_level(), SecurityLevel::IntegrityOnly);
}
