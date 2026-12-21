//! Checking a call head against policies: no policies, TLS peers whose
//! certificate can't be read or wasn't sent, and the log of a denial.

#[cfg(feature = "tls")]
use std::sync::Arc;

use super::check::check_all;
use super::{AuthorizationPolicy, Principal, Rule, StringMatch};
use crate::Code;
use crate::credentials::AuthInfo;
use crate::request::ConnectInfo;

/// A subscriber that wants every event, so the fields of `debug!` are built.
pub(super) struct Everything;

impl tracing::Subscriber for Everything {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The head of a call to `/pkg.Svc/Get` on a connection secured by `auth`.
fn head(auth: AuthInfo) -> http::request::Parts {
    let (mut head, ()) = http::Request::builder()
        .uri("/pkg.Svc/Get")
        .body(())
        .unwrap()
        .into_parts();
    head.extensions.insert(ConnectInfo {
        local: None,
        remote: None,
        auth,
        ..ConnectInfo::default()
    });
    head
}

/// Allows only an authenticated peer whose certificate names nothing: the
/// rule that tells a TLS peer without names from a plaintext one.
fn nameless_peers_only() -> AuthorizationPolicy {
    AuthorizationPolicy::new("nameless").allow_rule(
        Rule::new("nameless")
            .principal(Principal::Authenticated(Some(StringMatch::exact(""))))
            .permission(super::Permission::Any),
    )
}

/// With no policies, every call goes through.
#[test]
fn no_policies_allow_everything() {
    assert!(check_all(&[], &head(AuthInfo::INSECURE)).is_ok());
}

/// A denied call fails `PermissionDenied`, and says so in the log.
#[test]
fn a_denied_call_is_logged_and_fails() {
    let policy = nameless_peers_only();
    crate::test_support::keep_a_second_dispatcher();
    let err = tracing::subscriber::with_default(Everything, || {
        check_all(&[&policy], &head(AuthInfo::INSECURE))
    })
    .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(err.message(), "unauthorized RPC request rejected");
}

/// A TLS peer whose certificate can't be read is no authenticated
/// principal; one with an empty chain is a TLS peer without names.
#[cfg(feature = "tls")]
#[test]
fn unreadable_and_missing_certificates() {
    use crate::request::PeerCertificates;
    use rustls::pki_types::CertificateDer;

    let policy = nameless_peers_only();
    let mut garbage = head(AuthInfo::TLS);
    garbage
        .extensions
        .insert(PeerCertificates(Arc::new(vec![CertificateDer::from(
            b"not a certificate".to_vec(),
        )])));
    assert_eq!(
        check_all(&[&policy], &garbage).unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut empty = head(AuthInfo::TLS);
    empty
        .extensions
        .insert(PeerCertificates(Arc::new(Vec::new())));
    assert!(check_all(&[&policy], &empty).is_ok());
}

/// A policy checks an incoming call by its head, as a call filter would.
#[cfg(feature = "server")]
#[test]
fn a_policy_checks_an_incoming_call() {
    let policy = nameless_peers_only();
    let plaintext = head(AuthInfo::INSECURE);
    let call = crate::server::IncomingCall::new(&plaintext);
    assert_eq!(
        policy.check(&call).unwrap_err().code(),
        Code::PermissionDenied
    );
}
