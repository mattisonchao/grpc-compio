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
#[cfg(feature = "client")]
mod client {
    use std::future::Future;

    use super::*;
    use crate::Status;
    use crate::metadata::MetadataMap;

    /// Call credentials that keep the default transport security needs.
    struct Plain;

    impl CallCredentials for Plain {
        async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
            Ok(MetadataMap::new())
        }
    }

    /// The output of a future that never waits.
    fn ready<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(output) => output,
            std::task::Poll::Pending => panic!("the future waited"),
        }
    }

    /// Call credentials need transport security unless they say otherwise:
    /// a channel without it fails their calls.
    #[test]
    fn call_credentials_need_transport_security_by_default() {
        assert!(Plain.requires_transport_security());
        let credentials = ChannelCredentials::insecure().call_credentials_with(|| Plain);
        let binding = Binding::new(
            &credentials.calls,
            "example.com:443",
            SecurityLevel::NoSecurity,
            None,
        )
        .expect("a binding");
        let err = ready(binding.apply("/s.S/M", None, &mut MetadataMap::new())).unwrap_err();
        assert_eq!(err.code(), crate::Code::Unauthenticated);
    }

    /// Channel credentials and their binding show what they hold, not the
    /// credentials themselves.
    #[test]
    fn debug_forms_count_the_call_credentials() {
        let credentials = ChannelCredentials::local().call_credentials_with(|| Plain);
        assert_eq!(
            format!("{credentials:?}"),
            "ChannelCredentials { kind: Local, calls: CallCredentialsList(1) }"
        );
        let binding = Binding::new(
            &credentials.calls,
            "example.com:443",
            SecurityLevel::PrivacyAndIntegrity,
            None,
        )
        .expect("a binding");
        assert_eq!(
            format!("{binding:?}"),
            r#"Binding { credentials: 1, origin: "https://example.com", level: PrivacyAndIntegrity }"#
        );
    }
}
