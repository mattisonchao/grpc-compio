//! What a channel's call credentials binding and list show when debugged
//! (counts and the origin, never a credential), and what an attempt gives
//! the credentials it asks.

use super::*;

#[test]
fn a_binding_and_a_list_debug_without_their_credentials() {
    let list = CallCredentialsList::default();
    assert_eq!(format!("{list:?}"), "CallCredentialsList(0)");
    let binding = Binding::new(&list, "example.com:443");
    let debugged = format!("{binding:?}");
    assert!(debugged.starts_with("Binding"), "{debugged}");
    assert!(debugged.contains("credentials: 0"), "{debugged}");
    assert!(debugged.contains("https://example.com"), "{debugged}");
}

/// Answers with the auth type of the connection it was asked for.
struct ByAuth(Arc<std::sync::Mutex<Vec<(AuthType, SecurityLevel)>>>);

impl CallCredentials for ByAuth {
    async fn metadata(&self, info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        self.0
            .lock()
            .unwrap()
            .push((info.auth_type(), info.security_level()));
        let mut metadata = MetadataMap::new();
        let token = format!("{:?}", info.auth_type()).to_lowercase();
        metadata.insert("x-token", token.parse().unwrap());
        Ok(metadata)
    }
}

/// Never answers.
struct Stuck;

impl CallCredentials for Stuck {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        std::future::pending().await
    }
}

#[test]
fn an_attempt_describes_its_connection_and_bounds_the_credentials() {
    rt::test(|| async {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut list = CallCredentialsList::default();
        let shared = seen.clone();
        list.push_with(move || ByAuth(shared.clone()));
        let binding = Binding::new(&list, "h");
        for auth in [AuthInfo::ALTS, AuthInfo::TLS] {
            let attempt = Attempt {
                path: "/p.S/M",
                authority: None,
                auth,
                deadline: Some(rt::now() + std::time::Duration::from_secs(5)),
            };
            let mut metadata = MetadataMap::new();
            binding.apply(None, &attempt, &mut metadata).await.unwrap();
            let token = format!("{:?}", auth.auth_type()).to_lowercase();
            assert_eq!(metadata.get("x-token").unwrap(), token.as_str());
        }
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (AuthType::Alts, SecurityLevel::PrivacyAndIntegrity),
                (AuthType::Tls, SecurityLevel::PrivacyAndIntegrity)
            ]
        );

        // Credentials that never answer end at the deadline, adding nothing.
        let attempt = Attempt {
            path: "/p.S/M",
            authority: None,
            auth: AuthInfo::TLS,
            deadline: Some(rt::now() + std::time::Duration::from_millis(20)),
        };
        let mut metadata = MetadataMap::new();
        let stuck = PerCallCredentials::new(Stuck);
        let err = binding
            .apply(Some(&stuck), &attempt, &mut metadata)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        assert!(metadata.is_empty());
    });
}
