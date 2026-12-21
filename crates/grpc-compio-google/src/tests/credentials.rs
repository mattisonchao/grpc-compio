//! The credentials that fetch tokens, against fake servers; IAM; and the
//! shared token helpers.

use std::path::PathBuf;
use std::time::{Duration, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Code, Status, rt};

use super::fake::{AUTHORIZED_USER, FakeServer, closed_uri, env, reply, temp_file};
use crate::http::HttpClient;
use crate::identity::identity_token;
use crate::token::{metadata_server_from_env, metadata_server_from_host, parse_token_response};
use crate::{
    ComputeEngineCredentials, CredentialsError, IamCredentials, IdentityTokenCredentials,
    RefreshTokenCredentials, StsCredentials, StsOptions,
};

const TOKEN: &str = r#"{"access_token":"at-1","expires_in":3600,"token_type":"Bearer"}"#;

fn authorization(metadata: &Result<MetadataMap, Status>) -> String {
    let metadata = metadata.as_ref().unwrap();
    metadata
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

fn message(result: Result<MetadataMap, Status>) -> String {
    let status = result.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    status.message().to_owned()
}

#[test]
fn compute_engine_fetches_from_the_metadata_server() {
    rt::test(|| async {
        let server = FakeServer::json(200, TOKEN).await;
        let creds = ComputeEngineCredentials::default().metadata_server(server.uri());
        assert_eq!(
            authorization(&creds.header("https://a/x.A").await),
            "Bearer at-1"
        );
        assert_eq!(
            authorization(&creds.clone().header("https://a/x.A").await),
            "Bearer at-1"
        );
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(
            requests[0].path,
            "/computeMetadata/v1/instance/service-accounts/default/token"
        );
        assert_eq!(requests[0].header("metadata-flavor"), Some("Google"));
    });
}

#[test]
fn compute_engine_reports_failures() {
    rt::test(|| async {
        let server = FakeServer::json(404, "nope").await;
        let creds = ComputeEngineCredentials::new().metadata_server(server.uri());
        assert!(message(creds.header("https://a/x.A").await).contains("answered 404: nope"));
        let creds = ComputeEngineCredentials::new().metadata_server(closed_uri().await);
        assert!(message(creds.header("https://a/x.A").await).contains("metadata server"));
        let creds =
            ComputeEngineCredentials::with(Err("bad host".to_owned()), HttpClient::default());
        assert_eq!(message(creds.header("https://a/x.A").await), "bad host");
    });
}

#[test]
fn metadata_server_follows_gce_metadata_host() {
    assert_eq!(
        metadata_server_from_env(&env(&[])).unwrap().to_string(),
        "http://metadata.google.internal./"
    );
    assert_eq!(
        metadata_server_from_env(&env(&[("GCE_METADATA_HOST", "10.0.0.1:8080")]))
            .unwrap()
            .to_string(),
        "http://10.0.0.1:8080/"
    );
    assert!(
        metadata_server_from_host("bad host")
            .unwrap_err()
            .contains("GCE_METADATA_HOST")
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let not_utf8 = |_: &str| Some(std::ffi::OsString::from_vec(vec![0xff]));
        assert!(
            metadata_server_from_env(&not_utf8)
                .unwrap_err()
                .contains("UTF-8")
        );
    }
}

#[test]
fn token_responses() {
    rt::test(|| async {
        let token = parse_token_response(br#"{"access_token":"a","expires_in":10}"#).unwrap();
        assert_eq!(token.value.to_str().unwrap(), "Bearer a");
        let typed =
            parse_token_response(br#"{"access_token":"a","expires_in":10,"token_type":"MAC"}"#);
        assert_eq!(typed.unwrap().value.to_str().unwrap(), "MAC a");
        let error = |body: &[u8]| parse_token_response(body).err().unwrap();
        assert!(error(b"{").contains("invalid token response"));
        assert!(error(br#"{"expires_in":10}"#).contains("access_token"));
        assert!(error(br#"{"access_token":"a"}"#).contains("expires_in"));
        assert!(error(br#"{"access_token":"a\n","expires_in":1}"#).contains("header value"));
    });
}

fn jwt(claims: &str) -> String {
    format!("e30.{}.c2ln", URL_SAFE_NO_PAD.encode(claims))
}

#[test]
fn identity_tokens_expire_at_their_exp() {
    rt::test(|| async {
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let token = identity_token(&jwt(r#"{"exp":1600}"#), now).unwrap();
        let left = token.expires_at - rt::now();
        assert!(left <= Duration::from_secs(600) && left > Duration::from_secs(590));
        let expired = identity_token(&jwt(r#"{"exp":10}"#), now).unwrap();
        assert!(expired.expires_at <= rt::now());
        let error = |jwt: &str| identity_token(jwt, now).err().unwrap();
        assert!(error("a.b").contains("not a JWT"));
        assert!(error("a.b.c.d").contains("not a JWT"));
        assert!(error("a.!!.c").contains("base64url"));
        assert!(error(&format!("a.{}.c", URL_SAFE_NO_PAD.encode("x"))).contains("not JSON"));
        assert!(error(&jwt(r#"{"aud":"x"}"#)).contains("no exp"));
    });
}

#[test]
fn identity_tokens_come_from_the_metadata_server() {
    rt::test(|| async {
        let token = jwt(r#"{"exp":99999999999}"#);
        let body = format!("{token}\n");
        let server = FakeServer::start(move |_| Some(reply(200, &[], &body))).await;
        let creds =
            IdentityTokenCredentials::new("https://svc.example/a b").metadata_server(server.uri());
        assert_eq!(creds.audience(), "https://svc.example/a b");
        assert_eq!(
            authorization(&creds.header().await),
            format!("Bearer {token}")
        );
        let requests = server.requests();
        assert_eq!(
            requests[0].path,
            "/computeMetadata/v1/instance/service-accounts/default/identity\
             ?audience=https%3A%2F%2Fsvc.example%2Fa%20b"
        );
        assert_eq!(requests[0].header("metadata-flavor"), Some("Google"));

        let bad = FakeServer::start(|_| {
            Some(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n\xff".to_vec())
        })
        .await;
        let creds = IdentityTokenCredentials::new("a").metadata_server(bad.uri());
        assert!(message(creds.header().await).contains("not UTF-8"));
        let failing = FakeServer::json(500, "down").await;
        let creds = IdentityTokenCredentials::new("a").metadata_server(failing.uri());
        assert!(message(creds.header().await).contains("answered 500"));
    });
}

#[test]
fn refresh_tokens_are_exchanged() {
    rt::test(|| async {
        let server = FakeServer::json(200, TOKEN).await;
        let creds = RefreshTokenCredentials::from_json(AUTHORIZED_USER)
            .unwrap()
            .token_uri(format!("{}token", server.uri()).parse().unwrap());
        assert_eq!(authorization(&creds.header().await), "Bearer at-1");
        let requests = server.requests();
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[0].path, "/token");
        assert_eq!(
            requests[0].body,
            "client_id=cid&client_secret=csecret&refresh_token=rtoken&grant_type=refresh_token"
        );
        let debug = format!("{creds:?}");
        assert!(debug.contains("cid") && !debug.contains("csecret") && !debug.contains("rtoken"));
    });
}

#[test]
fn refresh_token_failures() {
    rt::test(|| async {
        let server = FakeServer::json(400, r#"{"error":"invalid_grant"}"#).await;
        let creds = RefreshTokenCredentials::from_json(AUTHORIZED_USER)
            .unwrap()
            .token_uri(server.uri());
        assert!(message(creds.header().await).contains("invalid_grant"));
        let creds = RefreshTokenCredentials::from_json(AUTHORIZED_USER)
            .unwrap()
            .token_uri(closed_uri().await);
        assert!(message(creds.header().await).contains("token endpoint"));
        // The default endpoint is Google's (not contacted in tests).
        let creds = RefreshTokenCredentials::from_json(AUTHORIZED_USER).unwrap();
        assert!(format!("{creds:?}").contains("https://oauth2.googleapis.com/token"));
        assert!(matches!(
            RefreshTokenCredentials::from_json(
                r#"{"type":"authorized_user","client_id":"a","client_secret":"b"}"#
            )
            .unwrap_err(),
            CredentialsError::MissingField("refresh_token")
        ));
        assert!(matches!(
            RefreshTokenCredentials::from_json(r#"{"client_id":"a"}"#).unwrap_err(),
            CredentialsError::MissingField("type")
        ));
    });
}

fn sts_json(extra: &str) -> String {
    format!(
        r#"{{"token_exchange_service_uri":"https://sts.example/v1/token","subject_token_path":"/s","subject_token_type":"urn:t"{extra}}}"#
    )
}

#[test]
fn sts_options_from_json() {
    let options = StsOptions::from_json(sts_json(
        r#","resource":"r","audience":"a","scope":"s","requested_token_type":"q","actor_token_path":"/a","actor_token_type":"at""#,
    ))
    .unwrap();
    let expected = StsOptions::new(
        "https://sts.example/v1/token".parse().unwrap(),
        "/s",
        "urn:t",
    )
    .resource("r".to_owned())
    .audience("a".to_owned())
    .scope("s".to_owned())
    .requested_token_type("q".to_owned())
    .actor_token_path(PathBuf::from("/a"))
    .actor_token_type("at".to_owned());
    assert_eq!(options, expected);
    assert_eq!(
        StsOptions::from_json(sts_json(r#","scope":null"#)).unwrap(),
        StsOptions::new(
            "https://sts.example/v1/token".parse().unwrap(),
            "/s",
            "urn:t"
        )
    );
    assert!(matches!(
        StsOptions::from_json(r#"{"token_exchange_service_uri":"ftp://x/"}"#).unwrap_err(),
        CredentialsError::InvalidUri(_)
    ));
    assert!(matches!(
        StsOptions::from_json(r#"{"token_exchange_service_uri":"http://bad host/"}"#).unwrap_err(),
        CredentialsError::InvalidUri(_)
    ));
    assert!(matches!(
        StsOptions::from_json(r#"{"token_exchange_service_uri":"https://x/"}"#).unwrap_err(),
        CredentialsError::MissingField("subject_token_path")
    ));
}

#[test]
fn sts_options_from_env() {
    rt::test(|| async {
        let file = temp_file("sts.json", sts_json(""));
        let options =
            StsOptions::from_env_with(&env(&[("STS_CREDENTIALS", file.to_str().unwrap())]));
        assert_eq!(
            options.unwrap(),
            StsOptions::new(
                "https://sts.example/v1/token".parse().unwrap(),
                "/s",
                "urn:t"
            )
        );
        assert!(matches!(
            StsOptions::from_env_with(&env(&[])).unwrap_err(),
            CredentialsError::EnvVar {
                name: "STS_CREDENTIALS",
                ..
            }
        ));
        assert!(matches!(
            StsOptions::from_env_with(&env(&[("STS_CREDENTIALS", "/no/such/file")])).unwrap_err(),
            CredentialsError::Io { .. }
        ));
        // The process environment has no STS_CREDENTIALS in tests.
        assert!(StsOptions::from_env().is_err());
    });
}

#[test]
fn sts_exchanges_the_subject_token() {
    rt::test(|| async {
        let server = FakeServer::json(200, TOKEN).await;
        let subject = temp_file("subject", "sub-1");
        let actor = temp_file("actor", "act&1");
        let options = StsOptions::new(server.uri(), &subject, "urn:sub")
            .resource("https://r".to_owned())
            .actor_token_path(actor.clone())
            .actor_token_type("urn:act".to_owned());
        let creds = StsCredentials::new(options.clone()).unwrap();
        assert_eq!(authorization(&creds.header().await), "Bearer at-1");
        assert_eq!(
            server.requests()[0].body,
            "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange\
             &subject_token=sub-1&subject_token_type=urn%3Asub&resource=https%3A%2F%2Fr\
             &actor_token=act%261&actor_token_type=urn%3Aact"
        );

        // Token files are read for every exchange.
        let missing =
            StsCredentials::new(options.clone().actor_token_path(PathBuf::from("/no/such")))
                .unwrap();
        assert!(message(missing.header().await).contains("/no/such"));
        let not_utf8 = temp_file("bin", [0xffu8]);
        let creds = StsCredentials::new(StsOptions::new(server.uri(), not_utf8, "t")).unwrap();
        assert!(message(creds.header().await).contains("not UTF-8"));
        let creds =
            StsCredentials::new(StsOptions::new(closed_uri().await, &subject, "t")).unwrap();
        assert!(message(creds.header().await).contains("token exchange service"));
        let failing = FakeServer::json(401, "denied").await;
        let creds = StsCredentials::new(StsOptions::new(failing.uri(), &subject, "t")).unwrap();
        assert!(message(creds.header().await).contains("401"));

        assert!(matches!(
            StsCredentials::new(StsOptions::new("ftp://x/".parse().unwrap(), &subject, "t"))
                .unwrap_err(),
            CredentialsError::InvalidUri(_)
        ));
    });
}

#[test]
fn iam_credentials_send_two_headers() {
    let creds = IamCredentials::new("tok", "sel").unwrap();
    let metadata = creds.header();
    assert_eq!(
        metadata.get("x-goog-iam-authorization-token").unwrap(),
        "tok"
    );
    assert_eq!(
        metadata.get("x-goog-iam-authority-selector").unwrap(),
        "sel"
    );
    let debug = format!("{creds:?}");
    assert!(debug.contains("sel") && !debug.contains("tok"), "{debug}");
    assert!(matches!(
        IamCredentials::new("a\n", "s").unwrap_err(),
        CredentialsError::InvalidMetadata("x-goog-iam-authorization-token")
    ));
    assert!(matches!(
        IamCredentials::new("a", "s\n").unwrap_err(),
        CredentialsError::InvalidMetadata("x-goog-iam-authority-selector")
    ));
}

#[test]
fn errors_display() {
    let io = CredentialsError::Io {
        path: "/x".into(),
        source: std::io::Error::other("boom"),
    };
    assert_eq!(io.to_string(), "cannot read /x: boom");
    assert!(std::error::Error::source(&io).is_some());
    for (error, text) in [
        (
            CredentialsError::NotFound,
            "no Google application default credentials found",
        ),
        (
            CredentialsError::MissingField("f"),
            "credentials JSON lacks the field \"f\"",
        ),
        (
            CredentialsError::UnsupportedType("t".into()),
            "unsupported credentials type \"t\"",
        ),
        (
            CredentialsError::InvalidKey("k".into()),
            "invalid private key: k",
        ),
        (CredentialsError::InvalidUri("u".into()), "invalid URI: u"),
        (
            CredentialsError::InvalidMetadata("h"),
            "invalid metadata value for h",
        ),
        (
            CredentialsError::InvalidValue {
                field: "f",
                reason: "r".into(),
            },
            "invalid f: r",
        ),
        (
            CredentialsError::InvalidJson { reason: "r".into() },
            "invalid credentials JSON: r",
        ),
        (
            CredentialsError::EnvVar {
                name: "E",
                reason: "r".into(),
            },
            "environment variable E: r",
        ),
    ] {
        assert_eq!(error.to_string(), text);
    }
}
