use super::*;

#[test]
fn bearer_tokens_must_be_visible_ascii() {
    assert!(BearerToken::new("abc.DEF-123_~+/=").is_ok());
    assert_eq!(
        BearerToken::new("").unwrap_err(),
        TokenError::NotVisibleAscii
    );
    assert_eq!(
        BearerToken::new("a b").unwrap_err(),
        TokenError::NotVisibleAscii
    );
    assert_eq!(
        BearerToken::new("é").unwrap_err(),
        TokenError::NotVisibleAscii
    );
    assert_eq!(
        BearerToken::new("a\nb").unwrap_err(),
        TokenError::NotVisibleAscii
    );
    let debug = format!("{:?}", BearerToken::new("secret").unwrap());
    assert!(!debug.contains("secret"), "{debug}");
}

/// Records what it was asked, and answers with `answer`.
#[derive(Clone)]
struct Probe {
    seen: Arc<std::sync::Mutex<Vec<String>>>,
    answer: Result<(&'static str, &'static str), Code>,
    secure: bool,
}

impl CallCredentials for Probe {
    async fn metadata(&self, info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        self.seen.lock().unwrap().push(format!(
            "{} {} {:?}",
            info.service_url(),
            info.method_name(),
            info.security_level()
        ));
        let (key, value) = self.answer.map_err(|code| Status::new(code, "no"))?;
        let mut metadata = MetadataMap::new();
        metadata.insert(key, value.parse().unwrap());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        self.secure
    }
}

fn probe(
    answer: Result<(&'static str, &'static str), Code>,
    secure: bool,
) -> (Probe, Arc<std::sync::Mutex<Vec<String>>>) {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let probe = Probe {
        seen: seen.clone(),
        answer,
        secure,
    };
    (probe, seen)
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

/// A binding, and the security of the connection its attempts pick.
struct Bound(Rc<Binding>, AuthInfo);

fn bind(list: &CallCredentialsList, authority: &str, level: SecurityLevel) -> Bound {
    let auth = AuthInfo::new(AuthType::Tls, level);
    Bound(Binding::new(list, authority), auth)
}

fn attempt<'a>(bound: &Bound, path: &'a str, authority: Option<&'a str>) -> Attempt<'a> {
    Attempt {
        path,
        authority,
        auth: bound.1,
        deadline: None,
    }
}

fn apply(bound: &Bound, path: &str) -> Result<MetadataMap, Status> {
    let mut metadata = MetadataMap::new();
    metadata.insert("x-app", "1".parse().unwrap());
    ready(
        bound
            .0
            .apply(None, &attempt(bound, path, None), &mut metadata),
    )?;
    Ok(metadata)
}

fn apply_per_call(
    bound: &Bound,
    per_call: &PerCallCredentials,
    authority: Option<&str>,
    metadata: &mut MetadataMap,
) -> Result<(), Status> {
    let attempt = attempt(bound, "/p.S/M", authority);
    ready(bound.0.apply(Some(per_call), &attempt, metadata))
}

#[test]
fn credentials_are_asked_in_order_and_merged() {
    let (a, seen_a) = probe(Ok(("x-a", "1")), true);
    let (b, seen_b) = probe(Ok(("x-a", "2")), true);
    let mut list = CallCredentialsList::default();
    list.push(a);
    list.push(b);
    let binding = bind(&list, "example.com:443", SecurityLevel::PrivacyAndIntegrity);
    let metadata = apply(&binding, "/pkg.Svc/Get").unwrap();
    let values: Vec<_> = metadata.get_all("x-a").iter().collect();
    assert_eq!(values, ["1", "2"]);
    assert_eq!(metadata.get("x-app").unwrap(), "1");
    assert_eq!(
        *seen_a.lock().unwrap(),
        ["https://example.com/pkg.Svc Get PrivacyAndIntegrity"]
    );
    assert_eq!(seen_b.lock().unwrap().len(), 1);
}

#[test]
fn the_port_stays_in_the_service_url_unless_443() {
    let (a, seen) = probe(Ok(("x-a", "1")), true);
    let mut list = CallCredentialsList::default();
    list.push(a);
    let binding = bind(&list, "host:8443", SecurityLevel::PrivacyAndIntegrity);
    apply(&binding, "/a.b.C/D").unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        ["https://host:8443/a.b.C D PrivacyAndIntegrity"]
    );
}

#[test]
fn secure_credentials_are_never_asked_on_an_insecure_channel() {
    let (open, seen_open) = probe(Ok(("x-a", "1")), false);
    let (secure, seen_secure) = probe(Ok(("x-b", "1")), true);
    let mut list = CallCredentialsList::default();
    list.push(open);
    list.push(secure);
    let binding = bind(&list, "h", SecurityLevel::NoSecurity);
    let err = apply(&binding, "/p.S/M").unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);
    assert!(seen_open.lock().unwrap().is_empty());
    assert!(seen_secure.lock().unwrap().is_empty());
    // Integrity alone isn't enough either.
    let binding = bind(&list, "h", SecurityLevel::IntegrityOnly);
    assert_eq!(
        apply(&binding, "/p.S/M").unwrap_err().code(),
        Code::Unauthenticated
    );
}

#[test]
fn insecure_credentials_go_over_plaintext() {
    let (open, seen) = probe(Ok(("x-a", "1")), false);
    let mut list = CallCredentialsList::default();
    list.push(open);
    let binding = bind(&list, "h", SecurityLevel::NoSecurity);
    let metadata = apply(&binding, "/p.S/M").unwrap();
    assert_eq!(metadata.get("x-a").unwrap(), "1");
    assert_eq!(*seen.lock().unwrap(), ["https://h/p.S M NoSecurity"]);
}

#[test]
fn failures_keep_their_code_unless_reserved_for_servers() {
    let cases = [
        (Code::Unauthenticated, Code::Unauthenticated),
        (Code::Unavailable, Code::Unavailable),
        (Code::PermissionDenied, Code::PermissionDenied),
        (Code::Internal, Code::Internal),
        (Code::InvalidArgument, Code::Internal),
        (Code::NotFound, Code::Internal),
        (Code::AlreadyExists, Code::Internal),
        (Code::FailedPrecondition, Code::Internal),
        (Code::Aborted, Code::Internal),
        (Code::OutOfRange, Code::Internal),
        (Code::DataLoss, Code::Internal),
    ];
    for (returned, expected) in cases {
        let (failing, _) = probe(Err(returned), true);
        let mut list = CallCredentialsList::default();
        list.push(failing);
        let binding = bind(&list, "h", SecurityLevel::PrivacyAndIntegrity);
        let err = apply(&binding, "/p.S/M").unwrap_err();
        assert_eq!(err.code(), expected, "{returned:?}");
    }
}

#[test]
fn a_binding_without_credentials_adds_nothing() {
    let list = CallCredentialsList::default();
    let binding = bind(&list, "h", SecurityLevel::NoSecurity);
    let metadata = apply(&binding, "/p.S/M").unwrap();
    assert_eq!(metadata.len(), 1);
}

#[test]
fn per_call_credentials_are_asked_in_order_under_the_channels_rules() {
    let (a, seen_a) = probe(Ok(("x-a", "1")), false);
    let (b, seen_b) = probe(Ok(("x-a", "2")), false);
    let mut per_call = PerCallCredentials::new(a);
    per_call.push(b);
    assert_eq!(format!("{per_call:?}"), "PerCallCredentials(2)");
    let list = CallCredentialsList::default();
    let binding = bind(&list, "h:443", SecurityLevel::NoSecurity);
    let mut metadata = MetadataMap::new();
    apply_per_call(&binding, &per_call, Some("other"), &mut metadata).unwrap();
    let values: Vec<_> = metadata.get_all("x-a").iter().collect();
    assert_eq!(values, ["1", "2"]);
    assert_eq!(*seen_a.lock().unwrap(), ["https://other/p.S M NoSecurity"]);
    assert_eq!(seen_b.lock().unwrap().len(), 1);

    // Credentials that need a secure connection are never asked on an
    // insecure one.
    let (secure, seen_secure) = probe(Ok(("x-s", "1")), true);
    let mut metadata = MetadataMap::new();
    let refused = apply_per_call(
        &binding,
        &PerCallCredentials::new(secure),
        None,
        &mut metadata,
    )
    .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);
    assert!(seen_secure.lock().unwrap().is_empty());

    // A reserved code becomes Internal.
    let (failing, _) = probe(Err(Code::NotFound), false);
    let failed = apply_per_call(
        &binding,
        &PerCallCredentials::new(failing),
        None,
        &mut metadata,
    )
    .unwrap_err();
    assert_eq!(failed.code(), Code::Internal);
}
