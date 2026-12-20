//! External account credentials with the AWS credential source, against a
//! fake EC2 metadata server and a fake Security Token Service.

use grpc_compio::rt;
use http::Uri;
use serde_json::{Value, json};

use super::external::{TOKEN, bearer, config, creds, failure, field, form, with};
use super::fake::{FakeServer, closed_uri, reply};
use crate::sigv4::{self, AwsKeys};

/// A fake EC2 metadata server: IMDSv2 session tokens, the zone, the role
/// and its keys. Requests without the session token fail when `v2` is set.
async fn ec2(v2: bool, keys: &'static str) -> FakeServer {
    FakeServer::start(move |r| {
        let authorized = !v2 || r.header("x-aws-ec2-metadata-token") == Some("session");
        match (r.method.as_str(), r.path.as_str()) {
            ("PUT", "/latest/api/token") => {
                assert_eq!(
                    r.header("x-aws-ec2-metadata-token-ttl-seconds"),
                    Some("300")
                );
                Some(reply(200, &[], "session"))
            }
            (_, _) if !authorized => Some(reply(401, &[], "no session")),
            ("GET", "/latest/meta-data/placement/availability-zone") => {
                Some(reply(200, &[], "us-east-2b"))
            }
            ("GET", "/latest/meta-data/iam/security-credentials") => {
                Some(reply(200, &[], "my-role"))
            }
            ("GET", "/latest/meta-data/iam/security-credentials/my-role") => {
                Some(reply(200, &[], keys))
            }
            _ => Some(reply(404, &[], "")),
        }
    })
    .await
}

const KEYS: &str = r#"{"AccessKeyId":"AKID","SecretAccessKey":"SECRET","Token":"SESSION"}"#;

fn aws_config(ec2: &FakeServer, sts: &FakeServer, imdsv2: bool) -> Value {
    let base = ec2.uri().to_string();
    let mut source = json!({
        "environment_id": "aws1",
        "region_url": format!("{base}latest/meta-data/placement/availability-zone"),
        "url": format!("{base}latest/meta-data/iam/security-credentials"),
        "regional_cred_verification_url": "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
    });
    if imdsv2 {
        source["imdsv2_session_token_url"] = json!(format!("{base}latest/api/token"));
    }
    with(
        with(
            config(source),
            "subject_token_type",
            json!("urn:ietf:params:aws:token-type:aws4_request"),
        ),
        "token_url",
        json!(sts.uri().to_string()),
    )
}

/// The AWS subject token the exchange got, decoded twice (form, then C++'s
/// own encoding) into its JSON.
fn aws_subject(sts: &FakeServer, n: usize) -> Value {
    let token = field(&form(&sts.requests()[n].body), "subject_token").to_owned();
    let json = percent_encoding::percent_decode_str(&token)
        .decode_utf8()
        .unwrap();
    serde_json::from_str(&json).unwrap()
}

fn header_of(subject: &Value, name: &str) -> String {
    subject["headers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["key"] == name)
        .unwrap()["value"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn aws_keys_from_the_metadata_server_with_imdsv2() {
    rt::test(|| async {
        let ec2 = ec2(true, KEYS).await;
        let sts = FakeServer::json(200, TOKEN).await;
        let creds = creds(aws_config(&ec2, &sts, true), &[]);
        assert_eq!(bearer(&creds).await, "Bearer sts-token");
        let paths: Vec<_> = ec2
            .requests()
            .iter()
            .map(|r| format!("{} {}", r.method, r.path))
            .collect();
        assert_eq!(
            paths,
            [
                "PUT /latest/api/token",
                "GET /latest/meta-data/placement/availability-zone",
                "GET /latest/meta-data/iam/security-credentials",
                "GET /latest/meta-data/iam/security-credentials/my-role",
            ]
        );
        let subject = aws_subject(&sts, 0);
        assert_eq!(subject["method"], "POST");
        assert_eq!(
            subject["url"],
            "https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
        );
        assert_eq!(header_of(&subject, "host"), "sts.us-east-2.amazonaws.com");
        assert_eq!(header_of(&subject, "x-amz-security-token"), "SESSION");
        assert!(
            header_of(&subject, "x-goog-cloud-target-resource")
                .starts_with("//iam.googleapis.com/")
        );
        let auth = header_of(&subject, "Authorization");
        assert!(
            auth.starts_with("AWS4-HMAC-SHA256 Credential=AKID/")
                && auth.contains("/us-east-2/sts/aws4_request"),
            "{auth}"
        );
        // The signature is SigV4 over these exact headers.
        let date = header_of(&subject, "x-amz-date");
        let keys = AwsKeys {
            access_key_id: "AKID".into(),
            secret_access_key: "SECRET".into(),
            token: Some("SESSION".into()),
        };
        let uri: Uri = subject["url"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            sigv4::sign(&keys, "POST", &uri, "us-east-2", "", &[], &date)["Authorization"],
            auth
        );
        assert!(
            sts.requests()[0]
                .header("x-goog-api-client")
                .unwrap()
                .contains("source/aws")
        );
    });
}

#[test]
fn aws_keys_from_the_environment() {
    rt::test(|| async {
        let ec2 = ec2(true, KEYS).await;
        let sts = FakeServer::json(200, TOKEN).await;
        // Region and keys from the environment: no metadata server at all.
        let vars = [
            ("AWS_REGION", "eu-west-1"),
            ("AWS_ACCESS_KEY_ID", "ENVKEY"),
            ("AWS_SECRET_ACCESS_KEY", "ENVSECRET"),
            ("AWS_SESSION_TOKEN", "ENVTOKEN"),
        ];
        bearer(&creds(aws_config(&ec2, &sts, true), &vars)).await;
        assert!(ec2.requests().is_empty());
        let subject = aws_subject(&sts, 0);
        assert_eq!(header_of(&subject, "host"), "sts.eu-west-1.amazonaws.com");
        assert_eq!(header_of(&subject, "x-amz-security-token"), "ENVTOKEN");
        assert!(header_of(&subject, "Authorization").contains("Credential=ENVKEY/"));
        // AWS_DEFAULT_REGION, keys without a session token, and no IMDSv2.
        let vars = [
            ("AWS_DEFAULT_REGION", "ap-south-1"),
            ("AWS_ACCESS_KEY_ID", "K"),
            ("AWS_SECRET_ACCESS_KEY", "S"),
        ];
        bearer(&creds(aws_config(&ec2, &sts, false), &vars)).await;
        let subject = aws_subject(&sts, 1);
        assert_eq!(header_of(&subject, "host"), "sts.ap-south-1.amazonaws.com");
        assert_eq!(header_of(&subject, "x-amz-security-token"), "");
        assert!(ec2.requests().is_empty());
        // Keys alone: the region still comes from the metadata server, after
        // an IMDSv2 session token.
        let vars = [("AWS_ACCESS_KEY_ID", "K"), ("AWS_SECRET_ACCESS_KEY", "S")];
        bearer(&creds(aws_config(&ec2, &sts, true), &vars)).await;
        let paths: Vec<_> = ec2.requests().iter().map(|r| r.path.clone()).collect();
        assert_eq!(
            paths,
            [
                "/latest/api/token",
                "/latest/meta-data/placement/availability-zone"
            ]
        );
    });
}

#[test]
fn aws_failures() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let ec2_v2 = ec2(true, KEYS).await;
        // Without IMDSv2 against a server that needs it.
        assert!(
            failure(&creds(aws_config(&ec2_v2, &sts, false), &[]))
                .await
                .contains("401")
        );
        for (keys, message) in [
            ("nope", "invalid AWS signing keys"),
            ("[]", "invalid AWS signing keys"),
            (r#"{"SecretAccessKey":"s","Token":"t"}"#, "AccessKeyId"),
            (r#"{"AccessKeyId":"a","Token":"t"}"#, "SecretAccessKey"),
            (r#"{"AccessKeyId":"a","SecretAccessKey":"s"}"#, "Token"),
        ] {
            let ec2 = ec2(false, keys).await;
            assert!(
                failure(&creds(aws_config(&ec2, &sts, false), &[]))
                    .await
                    .contains(message),
                "{keys}"
            );
        }
        let ec2 = ec2(false, KEYS).await;
        let mut no_url = aws_config(&ec2, &sts, false);
        no_url["credential_source"]
            .as_object_mut()
            .unwrap()
            .remove("url");
        assert!(
            failure(&creds(no_url, &[("AWS_REGION", "r")]))
                .await
                .contains("missing role name")
        );
        let mut bad = aws_config(&ec2, &sts, false);
        bad["credential_source"]["region_url"] = json!("http://bad host/");
        assert!(
            failure(&creds(bad, &[]))
                .await
                .contains("invalid region_url")
        );
        let mut bad = aws_config(&ec2, &sts, true);
        bad["credential_source"]["imdsv2_session_token_url"] = json!("http://bad host/");
        assert!(
            failure(&creds(bad, &[]))
                .await
                .contains("invalid imdsv2_session_token_url")
        );
        let mut bad = aws_config(&ec2, &sts, false);
        bad["credential_source"]["regional_cred_verification_url"] =
            json!("https://bad host/{region}");
        assert!(
            failure(&creds(bad, &[]))
                .await
                .contains("invalid regional_cred_verification_url")
        );
        let binary = FakeServer::start(|_| {
            Some(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n\xff".to_vec())
        })
        .await;
        let mut bad = aws_config(&ec2, &sts, false);
        bad["credential_source"]["region_url"] = json!(binary.uri().to_string());
        assert!(failure(&creds(bad, &[])).await.contains("not UTF-8"));
        // A metadata server that isn't there.
        let closed = closed_uri().await;
        let mut gone = aws_config(&ec2, &sts, true);
        gone["credential_source"]["imdsv2_session_token_url"] = json!(closed.to_string());
        assert!(
            failure(&creds(gone, &[]))
                .await
                .contains("AWS session token")
        );
    });
}
