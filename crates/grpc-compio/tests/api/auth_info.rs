//! `AuthInfo::new`, as a custom handshaker reports its connections.

use grpc_compio::credentials::{AuthInfo, AuthKind, Protection};

/// A new `AuthInfo` reports the type and level it was made with.
#[test]
fn a_new_auth_info_reports_what_it_was_made_with() {
    for (auth_type, level) in [
        (AuthKind::Insecure, Protection::None),
        (AuthKind::Tls, Protection::Privacy),
        (AuthKind::Local, Protection::Integrity),
        (AuthKind::Alts, Protection::Privacy),
    ] {
        let info = AuthInfo::new(auth_type, level);
        assert_eq!(info.kind(), auth_type);
        assert_eq!(info.protection(), level);
    }
    assert_eq!(
        AuthInfo::new(AuthKind::Tls, Protection::Privacy),
        AuthInfo::TLS
    );
}
