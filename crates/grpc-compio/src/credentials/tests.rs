use super::*;

#[test]
fn levels_are_ordered_weakest_first() {
    assert!(Protection::None < Protection::Integrity);
    assert!(Protection::Integrity < Protection::Privacy);
    assert_eq!(AuthInfo::default(), AuthInfo::INSECURE);
}

#[test]
fn local_tcp_is_not_private() {
    assert_eq!(AuthInfo::local(true).protection(), Protection::None);
    assert_eq!(AuthInfo::local(false).protection(), Protection::Privacy);
    assert_eq!(AuthInfo::local(false).kind(), AuthKind::Local);
    assert_eq!(AuthInfo::TLS.kind(), AuthKind::Tls);
}

#[test]
fn alts_is_private_and_others_say_what_they_give() {
    assert_eq!(AuthInfo::ALTS.kind(), AuthKind::Alts);
    assert_eq!(AuthInfo::ALTS.protection(), Protection::Privacy);
    const SIGNED: AuthInfo = AuthInfo::new(AuthKind::Alts, Protection::Integrity);
    assert_eq!(SIGNED.kind(), AuthKind::Alts);
    assert_eq!(SIGNED.protection(), Protection::Integrity);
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
        async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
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
            Protection::None,
            None,
        );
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
            Protection::Privacy,
            None,
        );
        assert_eq!(
            format!("{binding:?}"),
            r#"Binding { credentials: 1, origin: "https://example.com", level: Privacy }"#
        );
    }
}
