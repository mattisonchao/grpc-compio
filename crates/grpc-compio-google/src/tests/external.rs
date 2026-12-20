//! External account credentials: parsing, the file and URL credential
//! sources against fake servers, the token exchange and impersonation.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use grpc_compio::{Code, rt};
use serde_json::{Value, json};

use super::fake::{FakeServer, closed_uri, env, reply, temp_file};
use crate::external::{SharedEnv, impersonated_token};
use crate::{CredentialsError, ExternalAccountCredentials};

pub(super) const TOKEN: &str =
    r#"{"access_token":"sts-token","expires_in":3600,"token_type":"Bearer"}"#;

// --- Parsing -------------------------------------------------------------------

pub(super) fn config(source: Value) -> Value {
    json!({
        "type": "external_account",
        "audience": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/q",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "credential_source": source,
    })
}

fn parse_err(json: Value) -> CredentialsError {
    ExternalAccountCredentials::from_json(json.to_string()).unwrap_err()
}

pub(super) fn with(mut json: Value, key: &str, value: Value) -> Value {
    json[key] = value;
    json
}

fn without(mut json: Value, key: &str) -> Value {
    json.as_object_mut().unwrap().remove(key);
    json
}

#[test]
fn parses_as_cpp() {
    let file = config(json!({"file": "/t"}));
    let creds = ExternalAccountCredentials::from_json(file.to_string()).unwrap();
    let debug = format!("{creds:?}");
    assert!(
        debug.contains("file") && debug.contains("workloadIdentityPools"),
        "{debug}"
    );
    let url = config(
        json!({"url": "http://x/t", "headers": {"a": "b"}, "format": {"type": "json", "subject_token_field_name": "f"}}),
    );
    assert!(
        format!(
            "{:?}",
            ExternalAccountCredentials::from_json(url.to_string()).unwrap()
        )
        .contains("url")
    );
    let aws = config(
        json!({"environment_id": "aws1", "region_url": "http://r", "regional_cred_verification_url": "https://v"}),
    );
    assert!(
        format!(
            "{:?}",
            ExternalAccountCredentials::from_json(aws.to_string()).unwrap()
        )
        .contains("aws")
    );
    // Lifetimes as numbers or strings, at the limits.
    for lifetime in [json!(600), json!("43200")] {
        let json = with(
            file.clone(),
            "service_account_impersonation",
            json!({"token_lifetime_seconds": lifetime}),
        );
        ExternalAccountCredentials::from_json(json.to_string()).unwrap();
    }
    // A workforce pool may name its user project.
    let workforce = with(
        with(
            file.clone(),
            "audience",
            json!("//iam.googleapis.com/locations/global/workforcePools/pool/providers/prov"),
        ),
        "workforce_pool_user_project",
        json!("proj"),
    );
    ExternalAccountCredentials::from_json(workforce.to_string()).unwrap();
    // Unknown format types read as text, as in C++.
    ExternalAccountCredentials::from_json(
        config(json!({"file": "/t", "format": {"type": "xml"}})).to_string(),
    )
    .unwrap();
}

#[test]
fn refuses_what_cpp_refuses() {
    let file = config(json!({"file": "/t"}));
    assert!(
        matches!(parse_err(with(file.clone(), "type", json!("service_account"))), CredentialsError::UnsupportedType(t) if t == "service_account")
    );
    for field in [
        "type",
        "audience",
        "subject_token_type",
        "token_url",
        "credential_source",
    ] {
        assert!(
            matches!(parse_err(without(file.clone(), field)), CredentialsError::MissingField(f) if f == field),
            "{field}"
        );
    }
    assert!(matches!(
        parse_err(with(file.clone(), "token_url", json!(1))),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        parse_err(with(file.clone(), "credential_source", json!("x"))),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        parse_err(config(json!({}))),
        CredentialsError::InvalidJson { .. }
    ));
    for bad in [json!(599), json!(43_201), json!("x"), json!(true)] {
        let json = with(
            file.clone(),
            "service_account_impersonation",
            json!({"token_lifetime_seconds": bad}),
        );
        assert!(matches!(
            parse_err(json),
            CredentialsError::InvalidValue {
                field: "token_lifetime_seconds",
                ..
            }
        ));
    }
    for audience in [
        "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/q",
        "//iam.googleapis.com/locations/global/workforcePools/pool",
        "//iam.googleapis.com/locations/global/workforcePools/pool/providers/",
        "//iam.googleapis.com/locations/a/b/workforcePools/pool/providers/x",
        "//iam.googleapis.com/locations/global/workforcePools/p/q/providers/x",
        "//iam.googleapis.com/locations/global/workforcePools//providers/x",
        "//iam.googleapis.com/locations/global/other/p",
    ] {
        let json = with(
            with(file.clone(), "audience", json!(audience)),
            "workforce_pool_user_project",
            json!("p"),
        );
        assert!(
            matches!(
                parse_err(json),
                CredentialsError::InvalidValue {
                    field: "workforce_pool_user_project",
                    ..
                }
            ),
            "{audience}"
        );
    }
    // Sources.
    assert!(matches!(
        parse_err(config(json!({"file": 1}))),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        parse_err(config(json!({"url": "http://bad host/"}))),
        CredentialsError::InvalidUri(_)
    ));
    assert!(matches!(
        parse_err(config(json!({"url": "http://x", "headers": []}))),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        parse_err(config(json!({"url": "http://x", "headers": {"a": 1}}))),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        parse_err(config(json!({"file": "/t", "format": "json"}))),
        CredentialsError::InvalidJson { .. }
    ));
    assert!(matches!(
        parse_err(config(json!({"file": "/t", "format": {}}))),
        CredentialsError::MissingField("type")
    ));
    assert!(matches!(
        parse_err(config(json!({"file": "/t", "format": {"type": "json"}}))),
        CredentialsError::MissingField("subject_token_field_name")
    ));
    assert!(matches!(
        parse_err(config(json!({"environment_id": "aws2", "region_url": "x", "regional_cred_verification_url": "y"}))),
        CredentialsError::UnsupportedType(t) if t == "aws2"
    ));
    assert!(matches!(
        parse_err(config(
            json!({"environment_id": "aws1", "regional_cred_verification_url": "y"})
        )),
        CredentialsError::MissingField("region_url")
    ));
    assert!(matches!(
        parse_err(config(json!({"environment_id": "aws1", "region_url": "x"}))),
        CredentialsError::MissingField("regional_cred_verification_url")
    ));
}

// --- Fetching ------------------------------------------------------------------

/// Credentials from `json` reading only `vars` from the environment.
pub(super) fn creds(json: Value, vars: &[(&str, &str)]) -> ExternalAccountCredentials {
    let env: SharedEnv = Arc::new(env(vars));
    ExternalAccountCredentials::from_json(json.to_string())
        .unwrap()
        .env(env)
}

pub(super) async fn bearer(creds: &ExternalAccountCredentials) -> String {
    let metadata = creds.header().await.unwrap();
    metadata
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

pub(super) async fn failure(creds: &ExternalAccountCredentials) -> String {
    let status = creds.header().await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    status.message().to_owned()
}

/// The form fields of a request body, decoded.
pub(super) fn form(body: &str) -> Vec<(String, String)> {
    body.split('&')
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap();
            (
                k.to_owned(),
                percent_encoding::percent_decode_str(v)
                    .decode_utf8()
                    .unwrap()
                    .into_owned(),
            )
        })
        .collect()
}

pub(super) fn field<'a>(form: &'a [(String, String)], name: &str) -> &'a str {
    &form.iter().find(|(k, _)| k == name).unwrap().1
}

#[test]
fn a_file_token_is_exchanged() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let file = temp_file("subject", "file-token");
        let json = with(
            config(json!({"file": file})),
            "token_url",
            json!(format!("{}v1/token", sts.uri())),
        );
        let creds = creds(json, &[]).scopes(["s1", "s2"]);
        assert_eq!(bearer(&creds).await, "Bearer sts-token");
        let request = &sts.requests()[0];
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/v1/token");
        assert_eq!(
            request.header("content-type"),
            Some("application/x-www-form-urlencoded")
        );
        assert_eq!(request.header("authorization"), None);
        let client = request.header("x-goog-api-client").unwrap();
        assert!(
            client.starts_with("gl-rust/unknown auth/")
                && client.ends_with(
                    "google-byoid-sdk source/file sa-impersonation/false config-lifetime/false"
                ),
            "{client}"
        );
        let form = form(&request.body);
        let names: Vec<_> = form.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            names,
            [
                "audience",
                "grant_type",
                "requested_token_type",
                "subject_token_type",
                "subject_token",
                "scope",
                "options"
            ]
        );
        assert_eq!(
            field(&form, "grant_type"),
            "urn:ietf:params:oauth:grant-type:token-exchange"
        );
        assert_eq!(
            field(&form, "requested_token_type"),
            "urn:ietf:params:oauth:token-type:access_token"
        );
        assert_eq!(
            field(&form, "subject_token_type"),
            "urn:ietf:params:oauth:token-type:jwt"
        );
        assert_eq!(field(&form, "subject_token"), "file-token");
        assert_eq!(field(&form, "scope"), "s1 s2");
        assert_eq!(field(&form, "options"), r#"{"userProject":""}"#);
        assert!(field(&form, "audience").starts_with("//iam.googleapis.com/projects/1/"));
    });
}

#[test]
fn client_credentials_use_basic_auth_and_workforce_projects_their_option() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let file = temp_file("subject", "t");
        let base = with(
            config(json!({"file": file})),
            "token_url",
            json!(sts.uri().to_string()),
        );
        let client = with(
            with(base.clone(), "client_id", json!("id")),
            "client_secret",
            json!("secret"),
        );
        bearer(&creds(client, &[])).await;
        let request = &sts.requests()[0];
        // base64("id:secret")
        assert_eq!(request.header("authorization"), Some("Basic aWQ6c2VjcmV0"));
        assert_eq!(field(&form(&request.body), "options"), "{}");
        assert_eq!(
            field(&form(&request.body), "scope"),
            "https://www.googleapis.com/auth/cloud-platform"
        );
        // Only one of the two: no basic auth, and no userProject either.
        bearer(&creds(with(base.clone(), "client_id", json!("id")), &[])).await;
        let request = &sts.requests()[1];
        assert_eq!(request.header("authorization"), None);
        assert_eq!(field(&form(&request.body), "options"), "{}");
        let empty = with(
            with(base.clone(), "client_id", json!("")),
            "client_secret",
            json!(""),
        );
        bearer(&creds(empty, &[])).await;
        assert_eq!(sts.requests()[2].header("authorization"), None);
        let workforce = with(
            with(
                base,
                "audience",
                json!("//iam.googleapis.com/locations/global/workforcePools/pool/providers/prov"),
            ),
            "workforce_pool_user_project",
            json!("my-project"),
        );
        bearer(&creds(workforce, &[])).await;
        assert_eq!(
            field(&form(&sts.requests()[3].body), "options"),
            r#"{"userProject":"my-project"}"#
        );
    });
}

#[test]
fn json_formatted_sources() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let format = json!({"type": "json", "subject_token_field_name": "id_token"});
        let token_url = json!(sts.uri().to_string());
        let good = temp_file("subject.json", r#"{"id_token":"from-json"}"#);
        let creds_for = |path: &std::path::Path| {
            creds(
                with(
                    config(json!({"file": path, "format": format.clone()})),
                    "token_url",
                    token_url.clone(),
                ),
                &[],
            )
        };
        bearer(&creds_for(&good)).await;
        assert_eq!(
            field(&form(&sts.requests()[0].body), "subject_token"),
            "from-json"
        );
        for (contents, message) in [
            ("not json", "not a JSON object"),
            ("[1]", "not a JSON object"),
            (r#"{"other":"x"}"#, "\"id_token\""),
            (r#"{"id_token":1}"#, "\"id_token\""),
        ] {
            let path = temp_file("bad.json", contents);
            assert!(
                failure(&creds_for(&path)).await.contains(message),
                "{contents}"
            );
        }
        let binary = temp_file("bin", [0xffu8]);
        assert!(
            failure(&creds(
                with(
                    config(json!({"file": binary})),
                    "token_url",
                    token_url.clone()
                ),
                &[]
            ))
            .await
            .contains("not UTF-8")
        );
        let missing = creds(
            with(
                config(json!({"file": "/no/such/token"})),
                "token_url",
                token_url,
            ),
            &[],
        );
        assert!(failure(&missing).await.contains("/no/such/token"));
    });
}

#[test]
fn a_url_token_is_fetched_with_its_headers() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let source = FakeServer::start(|r| match r.path.as_str() {
            "/text" => Some(reply(200, &[], "url-token")),
            "/json" => Some(reply(200, &[], r#"{"access_token":"json-token"}"#)),
            "/binary" => Some(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n\xff".to_vec()),
            _ => Some(reply(404, &[], "no")),
        })
        .await;
        let token_url = json!(sts.uri().to_string());
        let at = |path: &str, format: Value| {
            let mut source_json = json!({"url": format!("{}{}", source.uri(), &path[1..]), "headers": {"Metadata": "True"}});
            if !format.is_null() {
                source_json["format"] = format;
            }
            creds(
                with(config(source_json), "token_url", token_url.clone()),
                &[],
            )
        };
        bearer(&at("/text", Value::Null)).await;
        assert_eq!(
            field(&form(&sts.requests()[0].body), "subject_token"),
            "url-token"
        );
        assert_eq!(source.requests()[0].header("metadata"), Some("True"));
        bearer(&at(
            "/json",
            json!({"type": "json", "subject_token_field_name": "access_token"}),
        ))
        .await;
        assert_eq!(
            field(&form(&sts.requests()[1].body), "subject_token"),
            "json-token"
        );
        assert!(
            failure(&at("/binary", Value::Null))
                .await
                .contains("not UTF-8")
        );
        assert!(failure(&at("/missing", Value::Null)).await.contains("404"));
        let closed = closed_uri().await;
        let gone = creds(
            with(
                config(json!({"url": closed.to_string()})),
                "token_url",
                token_url,
            ),
            &[],
        );
        assert!(failure(&gone).await.contains("subject token URL"));
    });
}

#[test]
fn token_exchange_failures() {
    rt::test(|| async {
        let file = temp_file("subject", "t");
        let bad_url = creds(
            with(
                config(json!({"file": file})),
                "token_url",
                json!("http://bad host/"),
            ),
            &[],
        );
        assert!(failure(&bad_url).await.contains("invalid token_url"));
        let refused = FakeServer::json(400, r#"{"error":"invalid_grant"}"#).await;
        let creds_400 = creds(
            with(
                config(json!({"file": file})),
                "token_url",
                json!(refused.uri().to_string()),
            ),
            &[],
        );
        assert!(failure(&creds_400).await.contains("invalid_grant"));
    });
}

#[test]
fn a_service_account_is_impersonated() {
    rt::test(|| async {
        let server = FakeServer::start(|r| match r.path.as_str() {
            "/sts" => Some(reply(200, &[], TOKEN)),
            "/impersonate" => Some(reply(
                200,
                &[],
                r#"{"accessToken":"sa-token","expireTime":"2999-01-01T00:00:00Z"}"#,
            )),
            "/bad-json" => Some(reply(200, &[], "{")),
            "/no-token" => Some(reply(200, &[], r#"{"expireTime":"2999-01-01T00:00:00Z"}"#)),
            "/bad-time" => Some(reply(
                200,
                &[],
                r#"{"accessToken":"a","expireTime":"tomorrow"}"#,
            )),
            "/sts-no-token" => Some(reply(200, &[], r#"{"expires_in":1}"#)),
            "/sts-bad-json" => Some(reply(200, &[], "nope")),
            _ => Some(reply(404, &[], "")),
        })
        .await;
        let file = temp_file("subject", "t");
        let at = |sts: &str, impersonate: &str| {
            let json = with(
                with(
                    config(json!({"file": file})),
                    "token_url",
                    json!(format!("{}{}", server.uri(), &sts[1..])),
                ),
                "service_account_impersonation_url",
                json!(format!("{}{}", server.uri(), &impersonate[1..])),
            );
            with(
                json,
                "service_account_impersonation",
                json!({"token_lifetime_seconds": 1200}),
            )
        };
        let impersonated = creds(at("/sts", "/impersonate"), &[]).scopes(["a", "b"]);
        assert_eq!(bearer(&impersonated).await, "Bearer sa-token");
        let requests = server.requests();
        // The exchange asks for cloud-platform; the impersonation for the scopes.
        assert_eq!(
            field(&form(&requests[0].body), "scope"),
            "https://www.googleapis.com/auth/cloud-platform"
        );
        assert!(
            requests[0]
                .header("x-goog-api-client")
                .unwrap()
                .ends_with("sa-impersonation/true config-lifetime/true")
        );
        assert_eq!(requests[1].path, "/impersonate");
        assert_eq!(
            requests[1].header("authorization"),
            Some("Bearer sts-token")
        );
        assert_eq!(requests[1].body, "scope=a%20b&lifetime=1200s");
        // No scopes: cloud-platform.
        bearer(&creds(at("/sts", "/impersonate"), &[])).await;
        assert_eq!(
            server.requests()[3].body,
            "scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcloud-platform&lifetime=1200s"
        );
        for (sts, impersonate, message) in [
            (
                "/sts",
                "/bad-json",
                "invalid service account impersonation response",
            ),
            ("/sts", "/no-token", "no accessToken"),
            ("/sts", "/bad-time", "no valid expireTime"),
            ("/sts", "/missing", "404"),
            ("/sts-no-token", "/impersonate", "no access_token"),
            (
                "/sts-bad-json",
                "/impersonate",
                "invalid token exchange response",
            ),
        ] {
            assert!(
                failure(&creds(at(sts, impersonate), &[]))
                    .await
                    .contains(message),
                "{sts} {impersonate}"
            );
        }
        let bad = with(
            at("/sts", "/impersonate"),
            "service_account_impersonation_url",
            json!("http://bad host/"),
        );
        assert!(
            failure(&creds(bad, &[]))
                .await
                .contains("invalid service_account_impersonation_url")
        );
    });
}

#[test]
fn impersonated_tokens_expire_at_their_expire_time() {
    rt::test(|| async {
        let now = UNIX_EPOCH + Duration::from_secs(1_797_760_800);
        let token = impersonated_token(
            br#"{"accessToken":"a","expireTime":"2026-12-20T11:00:00Z"}"#,
            now,
        )
        .unwrap();
        let left = token.expires_at - rt::now();
        assert!(left <= Duration::from_secs(3600) && left > Duration::from_secs(3590));
        let past = impersonated_token(
            br#"{"accessToken":"a","expireTime":"2000-01-01T00:00:00Z"}"#,
            now,
        )
        .unwrap();
        assert!(past.expires_at <= rt::now());
    });
}

#[test]
fn adc_reads_external_account_files() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let subject = temp_file("subject", "t");
        let file = temp_file(
            "ext.json",
            with(
                config(json!({"file": subject})),
                "token_url",
                json!(sts.uri().to_string()),
            )
            .to_string(),
        );
        let creds = crate::DefaultCredentials::builder()
            .credentials_file(file.clone())
            .build_with(&env(&[]))
            .await
            .unwrap();
        assert_eq!(
            creds.source(),
            &crate::CredentialsSource::EnvironmentFile(file)
        );
        let metadata = creds.header("https://a/x.A").await.unwrap();
        assert_eq!(metadata.get("authorization").unwrap(), "Bearer sts-token");
    });
}
