//! Service account JWT access credentials.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use grpc_compio::rt;
use ring::signature::{KeyPair, RSA_PKCS1_2048_8192_SHA256, RsaKeyPair, UnparsedPublicKey};
use rustls_pki_types::PrivatePkcs8KeyDer;
use rustls_pki_types::pem::PemObject;
use serde_json::{Value, json};

use super::fake::{TEST_KEY, service_account_json};
use crate::{CredentialsError, ServiceAccountJwtAccessCredentials};

fn credentials() -> ServiceAccountJwtAccessCredentials {
    ServiceAccountJwtAccessCredentials::from_json(service_account_json()).unwrap()
}

/// Checks `jwt`'s signature with the test key's public half and returns
/// its header and claims.
fn verify(jwt: &str) -> (Value, Value) {
    let der = PrivatePkcs8KeyDer::from_pem_slice(TEST_KEY.as_bytes()).unwrap();
    let key = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).unwrap();
    let (signed, signature) = jwt.rsplit_once('.').unwrap();
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key.public_key().as_ref())
        .verify(
            signed.as_bytes(),
            &URL_SAFE_NO_PAD.decode(signature).unwrap(),
        )
        .expect("the signature verifies");
    let (header, claims) = signed.split_once('.').unwrap();
    let decode =
        |part: &str| serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap();
    (decode(header), decode(claims))
}

#[test]
fn signs_a_jwt_for_the_audience() {
    let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let jwt = credentials()
        .token_lifetime(Duration::from_secs(600))
        .sign("https://example.com/pkg.Service", now)
        .unwrap();
    let (header, claims) = verify(&jwt);
    assert_eq!(
        header,
        json!({"alg": "RS256", "typ": "JWT", "kid": "key-1"})
    );
    assert_eq!(
        claims,
        json!({
            "iss": "sa@test.iam.gserviceaccount.com",
            "sub": "sa@test.iam.gserviceaccount.com",
            "aud": "https://example.com/pkg.Service",
            "iat": 1_700_000_000u64,
            "exp": 1_700_000_600u64,
        })
    );
}

#[test]
fn lifetime_is_at_most_an_hour() {
    let jwt = credentials()
        .token_lifetime(Duration::from_secs(7200))
        .sign("aud", UNIX_EPOCH)
        .unwrap();
    assert_eq!(verify(&jwt).1["exp"], 3600);
}

#[test]
fn tokens_are_cached_per_service_url() {
    rt::test(|| async {
        let creds = credentials();
        let a = creds.header("https://a/x.A").unwrap();
        let again = creds.clone().header("https://a/x.A").unwrap();
        assert_eq!(a.get("authorization"), again.get("authorization"));
        let b = creds.header("https://b/x.B").unwrap();
        let value = b.get("authorization").unwrap().to_str().unwrap();
        let jwt = value.strip_prefix("Bearer ").unwrap();
        assert_eq!(verify(jwt).1["aud"], "https://b/x.B");
        // A full cache drops its oldest entry.
        for i in 0..20 {
            creds.header(&format!("https://c{i}/x.C")).unwrap();
        }
        assert_eq!(creds.inner_cache_len(), 16);
    });
}

#[test]
fn short_lived_tokens_are_signed_again() {
    rt::test(|| async {
        let creds = credentials().token_lifetime(Duration::from_secs(30));
        creds.header("https://a/x.A").unwrap();
        assert_eq!(creds.inner_cache_len(), 1);
        // Within a minute of expiry, so dropped and signed again.
        creds.header("https://a/x.A").unwrap();
        assert_eq!(creds.inner_cache_len(), 1);
        let now = SystemTime::now();
        let jwt = creds.sign("x", now).unwrap();
        let iat = now.duration_since(UNIX_EPOCH).unwrap().as_secs();
        assert_eq!(verify(&jwt).1["exp"], iat + 30);
    });
}

#[test]
fn refuses_bad_keys() {
    let with = |change: &dyn Fn(&mut serde_json::Map<String, Value>)| {
        let mut map: serde_json::Map<String, Value> =
            serde_json::from_str(&service_account_json()).unwrap();
        change(&mut map);
        ServiceAccountJwtAccessCredentials::from_json(Value::Object(map).to_string()).unwrap_err()
    };
    assert!(matches!(
        with(&|m| {
            m.insert("type".into(), "authorized_user".into());
        }),
        CredentialsError::UnsupportedType(t) if t == "authorized_user"
    ));
    assert!(matches!(
        with(&|m| {
            m.remove("client_email");
        }),
        CredentialsError::MissingField("client_email")
    ));
    assert!(matches!(
        with(&|m| {
            m.remove("private_key");
        }),
        CredentialsError::MissingField("private_key")
    ));
    assert!(matches!(
        with(&|m| {
            m.insert("private_key_id".into(), 7.into());
        }),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        with(&|m| {
            m.insert("private_key".into(), "not a key".into());
        }),
        CredentialsError::InvalidKey(_)
    ));
    assert!(matches!(
        with(&|m| {
            m.insert(
                "private_key".into(),
                "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".into(),
            );
        }),
        CredentialsError::InvalidKey(_)
    ));
    assert!(matches!(
        ServiceAccountJwtAccessCredentials::from_json("[]").unwrap_err(),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        ServiceAccountJwtAccessCredentials::from_json("{").unwrap_err(),
        CredentialsError::InvalidJson { .. }
    ));
}

#[test]
fn debug_hides_the_key() {
    let debug = format!("{:?}", credentials());
    assert!(debug.contains("sa@test.iam.gserviceaccount.com"), "{debug}");
    assert!(!debug.contains("PRIVATE"), "{debug}");
}
