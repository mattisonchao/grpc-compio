//! The 0.12 names that 0.13 renamed still work, with a deprecation warning,
//! and mean what the new names do.
#![allow(deprecated)]

use grpc_compio::credentials::{AuthInfo, AuthKind, AuthType, Protection, SecurityLevel};

#[test]
fn the_old_credentials_names_are_the_new_ones() {
    for info in [AuthInfo::INSECURE, AuthInfo::TLS, AuthInfo::ALTS] {
        assert_eq!(info.auth_type(), info.kind());
        assert_eq!(info.security_level(), info.protection());
    }
    let level: SecurityLevel = SecurityLevel::PrivacyAndIntegrity;
    assert_eq!(level, Protection::Privacy);
    assert_eq!(Protection::NoSecurity, Protection::None);
    assert_eq!(Protection::IntegrityOnly, Protection::Integrity);
    let kind: AuthType = AuthKind::Tls;
    assert_eq!(kind, AuthKind::Tls);
}

#[cfg(feature = "server")]
#[test]
fn the_old_keepalive_enforcement_names_still_build() {
    use std::time::Duration;

    use grpc_compio::server::Server;

    let old = Server::builder()
        .http2_keepalive_min_time(Duration::from_secs(10))
        .http2_keepalive_permit_without_stream(true);
    let new = Server::builder()
        .http2_keepalive_min_interval(Duration::from_secs(10))
        .http2_keepalive_permit_while_idle(true);
    assert_eq!(format!("{old:?}"), format!("{new:?}"));
}

#[test]
fn the_old_interceptor_layer_names_still_build() {
    use grpc_compio::service::{Intercept, InterceptorLayer, interceptor};
    use grpc_compio::{Request, Status};

    type Check = fn(Request<()>) -> Result<Request<()>, Status>;
    fn check(request: Request<()>) -> Result<Request<()>, Status> {
        Ok(request)
    }
    let old: Intercept<Check> = Intercept(check);
    let new = InterceptorLayer::new(check as Check);
    let free = interceptor(check as Check);
    assert_eq!(old.0 as usize, new.0 as usize);
    assert_eq!(free.0 as usize, new.0 as usize);
}
