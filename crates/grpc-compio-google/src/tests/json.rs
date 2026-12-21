//! Credentials JSON the parsers refuse: each field's own error.

use serde_json::{Map, Value, json};

use crate::{RefreshTokenCredentials, StsOptions};

/// A complete STS options file, every optional field set.
fn sts_options() -> Map<String, Value> {
    let options = json!({
        "token_exchange_service_uri": "https://sts.example.com/v1/token",
        "subject_token_path": "/var/run/subject",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "resource": "https://backend.example.com",
        "audience": "backend",
        "scope": "https://www.googleapis.com/auth/cloud-platform",
        "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "actor_token_path": "/var/run/actor",
        "actor_token_type": "urn:ietf:params:oauth:token-type:jwt",
    });
    options.as_object().unwrap().clone()
}

/// STS options fail on a missing required field, on any field that isn't a
/// string, on a token exchange URI that isn't http(s), and on JSON that isn't
/// an object.
#[test]
fn sts_options_refuse_each_bad_field() {
    let parse = |map: Map<String, Value>| StsOptions::from_json(Value::Object(map).to_string());
    assert!(parse(sts_options()).is_ok());
    for field in [
        "token_exchange_service_uri",
        "subject_token_path",
        "subject_token_type",
    ] {
        let mut map = sts_options();
        map.remove(field);
        assert_eq!(
            parse(map).unwrap_err().to_string(),
            format!("credentials JSON lacks the field {field:?}"),
        );
    }
    for field in sts_options().keys() {
        let mut map = sts_options();
        map.insert(field.clone(), 7.into());
        assert_eq!(
            parse(map).unwrap_err().to_string(),
            format!("invalid credentials JSON: {field} is not a string"),
        );
    }
    let mut map = sts_options();
    map.insert(
        "token_exchange_service_uri".into(),
        "ftp://sts.example.com".into(),
    );
    let error = parse(map).unwrap_err().to_string();
    assert!(error.starts_with("invalid URI: "), "{error}");
    assert_eq!(
        StsOptions::from_json("[]").unwrap_err().to_string(),
        "invalid credentials JSON: not a JSON object",
    );
}

/// A complete `authorized_user` file.
fn authorized_user() -> Map<String, Value> {
    let user = json!({
        "type": "authorized_user",
        "client_id": "id",
        "client_secret": "secret",
        "refresh_token": "refresh",
    });
    user.as_object().unwrap().clone()
}

/// Refresh-token credentials fail on each missing secret and on JSON that
/// isn't an object.
#[test]
fn refresh_token_credentials_refuse_each_missing_secret() {
    let parse = |map: Map<String, Value>| {
        RefreshTokenCredentials::from_json(Value::Object(map).to_string())
    };
    assert!(parse(authorized_user()).is_ok());
    for field in ["client_id", "client_secret", "refresh_token"] {
        let mut map = authorized_user();
        map.remove(field);
        assert_eq!(
            parse(map).unwrap_err().to_string(),
            format!("credentials JSON lacks the field {field:?}"),
        );
    }
    assert_eq!(
        RefreshTokenCredentials::from_json("[]")
            .unwrap_err()
            .to_string(),
        "invalid credentials JSON: not a JSON object",
    );
}
