use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;

use super::*;
use crate::Code;

/// A JWT whose payload is `payload`.
fn jwt(payload: &str) -> String {
    let b64 = |s: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(s);
    format!("{}.{}.sig", b64(r#"{"alg":"none"}"#), b64(payload))
}

/// A JWT expiring `secs` from now (wall clock).
fn expiring_in(secs: u64) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    jwt(&format!(r#"{{"exp": {}, "sub": "s"}}"#, now + secs))
}

struct TempFile(std::path::PathBuf);

impl TempFile {
    fn new(test: &str) -> Self {
        TempFile(
            std::env::temp_dir().join(format!("grpc-compio-jwt-{}-{test}", std::process::id())),
        )
    }

    fn write(&self, contents: &str) {
        std::fs::write(&self.0, contents).unwrap();
    }

    fn remove(&self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        self.remove();
    }
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

fn text(v: &AsciiMetadataValue) -> String {
    v.to_str().unwrap().to_owned()
}

#[test]
fn reads_caches_and_refreshes_near_expiry() {
    let file = TempFile::new("cache");
    let first = expiring_in(3600);
    file.write(&format!("{first}\r\n"));
    let creds = JwtTokenFileCallCredentials::new(&file.0);
    assert_eq!(creds.path(), file.0);
    let t0 = Instant::now();
    assert_eq!(text(&creds.token(t0).unwrap()), bearer(&first));
    assert!(creds.token(t0).unwrap().is_sensitive());

    // Cached: a new file isn't read yet, by this credential or a clone.
    let second = expiring_in(7200);
    file.write(&second);
    assert_eq!(text(&creds.clone().token(t0).unwrap()), bearer(&first));
    // Within a minute of 30 s before exp: read again.
    let near1 = t0 + Duration::from_secs(3600 - 30 - 50);
    assert_eq!(text(&creds.token(near1).unwrap()), bearer(&second));

    // A failing refresh keeps the cached token, and backs off.
    file.remove();
    let near = near1 + Duration::from_secs(7200 - 30 - 50);
    assert_eq!(text(&creds.token(near).unwrap()), bearer(&second));
    file.write(&first);
    assert_eq!(text(&creds.token(near).unwrap()), bearer(&second));
    // After the backoff (at most 1.2 s the first time), read again.
    let later = near + Duration::from_secs(2);
    assert_eq!(text(&creds.token(later).unwrap()), bearer(&first));
}

#[test]
fn failures_back_off_before_the_next_read() {
    let file = TempFile::new("backoff");
    let creds = JwtTokenFileCallCredentials::new(&file.0);
    let t0 = Instant::now();
    let e = creds.token(t0).unwrap_err();
    assert_eq!(e.code(), Code::Unavailable);
    assert!(e.message().contains("reading"), "{e:?}");
    // While backing off, the same error, without reading.
    let token = expiring_in(3600);
    file.write(&token);
    assert_eq!(creds.token(t0).unwrap_err().code(), Code::Unavailable);
    assert_eq!(
        text(&creds.token(t0 + Duration::from_secs(2)).unwrap()),
        bearer(&token)
    );

    // An invalid token: UNAUTHENTICATED, also backed off.
    let file = TempFile::new("invalid");
    file.write("not-a-jwt");
    let creds = JwtTokenFileCallCredentials::new(&file.0);
    assert_eq!(creds.token(t0).unwrap_err().code(), Code::Unauthenticated);
    file.write(&token);
    assert_eq!(creds.token(t0).unwrap_err().code(), Code::Unauthenticated);
    // Backoff grows: after a second failure, 1 s is not always enough, but
    // 3 s always is (1.6 s × 1.2).
    file.write("still.not");
    let t1 = t0 + Duration::from_secs(2);
    assert!(creds.token(t1).is_err());
    file.write(&token);
    assert!(creds.token(t1 + Duration::from_secs(3)).is_ok());
}

#[test]
fn an_expired_token_is_used_once_then_read_again() {
    let file = TempFile::new("expired");
    let past = jwt(r#"{"exp": 1}"#);
    file.write(&past);
    let creds = JwtTokenFileCallCredentials::new(&file.0);
    let t0 = Instant::now();
    assert_eq!(text(&creds.token(t0).unwrap()), bearer(&past));
    let fresh = expiring_in(3600);
    file.write(&fresh);
    assert_eq!(text(&creds.token(t0).unwrap()), bearer(&fresh));
}

#[test]
fn the_exp_claim_is_required() {
    let wall = SystemTime::now();
    assert_eq!(
        jwt_expiry(&jwt(r#"{"exp": 100}"#)).unwrap(),
        UNIX_EPOCH + Duration::from_secs(100)
    );
    // Padded base64 is accepted too.
    let padded = format!(
        "a.{}.c",
        base64::engine::general_purpose::URL_SAFE.encode(r#"{"exp":1}"#)
    );
    assert!(jwt_expiry(&padded).is_ok());
    for bad in [
        "a.b".to_owned(),
        "a.b.c.d".to_owned(),
        "a.!!.c".to_owned(),
        jwt("not json"),
        jwt(r#"{"sub": "s"}"#),
        jwt(r#"{"exp": "soon"}"#),
        jwt(r#"{"exp": -1}"#),
        jwt(&format!(r#"{{"exp": {}}}"#, u64::MAX)),
    ] {
        let e = jwt_expiry(&bad).unwrap_err();
        assert_eq!(e.code(), Code::Unauthenticated, "{bad}");
    }
    // A token that can't be a header value.
    let file = TempFile::new("header");
    file.write(&format!("{}\u{7f}", jwt(r#"{"exp": 100}"#)));
    let e = read_token(&file.0, wall).unwrap_err();
    assert_eq!(e.code(), Code::Unauthenticated);
}

#[test]
fn metadata_is_an_authorization_header() {
    let file = TempFile::new("metadata");
    let token = expiring_in(3600);
    file.write(&token);
    let creds = JwtTokenFileCallCredentials::new(&file.0);
    assert!(creds.requires_transport_security());
    assert!(format!("{creds:?}").contains("JwtTokenFileCallCredentials"));
    crate::rt::test(|| {
        let creds = creds.clone();
        let token = token.clone();
        async move {
            let metadata = creds.metadata(&RequestInfo::for_test()).await.unwrap();
            assert_eq!(
                metadata.get("authorization").unwrap().to_str().unwrap(),
                bearer(&token)
            );
        }
    });
}

/// Only one trailing newline is dropped; C++ sends the file as it is.
#[test]
fn only_a_trailing_newline_is_dropped() {
    let file = TempFile::new("newline");
    let wall = SystemTime::now();
    let token = expiring_in(3600);
    for (contents, sent) in [
        (format!("{token}\n"), Some(bearer(&token))),
        (format!("{token}\r\n"), Some(bearer(&token))),
        (token.clone(), Some(bearer(&token))),
        // Other whitespace stays, as in C++: here, a valid header.
        (format!(" {token}"), Some(format!("Bearer  {token}"))),
        // A second newline stays: not a valid header.
        (format!("{token}\n\n"), None),
    ] {
        file.write(&contents);
        match (read_token(&file.0, wall), sent) {
            (Ok((value, _)), Some(sent)) => assert_eq!(text(&value), sent),
            (Err(e), None) => assert_eq!(e.code(), Code::Unauthenticated),
            (other, sent) => panic!("{contents:?}: {other:?} / {sent:?}"),
        }
    }
}
