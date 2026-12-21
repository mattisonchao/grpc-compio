//! Regional access boundaries: the experiment variable, the lookup and its
//! cache, backoff and regional endpoints, Compute Engine's email lookup,
//! and each credential that sends the header. Fake IAM and metadata
//! servers only.

use std::sync::Arc;
use std::time::Duration;

use grpc_compio::metadata::{AsciiMetadataValue, MetadataMap};
use grpc_compio::rt;
use serde_json::{Value, json};

use super::fake::{FakeServer, closed_uri, env, reply, service_account_json, temp_file};
use crate::compute_engine::ComputeEngineCredentials;
use crate::external::{SharedEnv, rab_url, workforce_pool_id, workload_pool};
use crate::http::HttpClient;
use crate::rab::{ENV, EmailRab, Rab, enabled, host_of, is_valid_email, service_account_url};
use crate::{ExternalAccountCredentials, ServiceAccountJwtAccessCredentials};

const LOCATIONS: &str = r#"{"encodedLocations":"0xA30","locations":["us-central1"]}"#;
const TOKEN: &str = r#"{"access_token":"at","expires_in":3600}"#;
const URL: &str = "https://pubsub.googleapis.com/google.pubsub.v1.Publisher";

/// A fake IAM credentials service answering every lookup with `body`.
async fn iam(status: u16, body: &'static str) -> FakeServer {
    FakeServer::start(move |_| Some(reply(status, &[], body))).await
}

fn token() -> AsciiMetadataValue {
    "Bearer tok".parse().unwrap()
}

fn allowed(rab: &Rab, url: &str) -> Option<String> {
    let mut metadata = MetadataMap::new();
    rab.apply(&token(), url, &mut metadata);
    metadata
        .get("x-allowed-locations")
        .map(|v| v.to_str().unwrap().to_owned())
}

/// Waits until `done`, giving background lookups a chance to run.
async fn eventually(mut done: impl FnMut() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting");
}

#[test]
fn the_variable_reads_as_cpp_does() {
    assert!(!enabled(&env(&[])));
    for on in ["true", "TRUE", "yes", "Yes", "1"] {
        assert!(enabled(&env(&[(ENV, on)])), "{on}");
    }
    for off in ["false", "no", "0", "on", "2", ""] {
        assert!(!enabled(&env(&[(ENV, off)])), "{off:?}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let not_utf8 = |_: &str| Some(std::ffi::OsString::from_vec(vec![0xff]));
        assert!(!enabled(&not_utf8));
    }
}

#[test]
fn hosts_and_emails() {
    assert_eq!(host_of("https://a.example.com/pkg.S"), "a.example.com");
    assert_eq!(host_of("https://a.example.com:8443/pkg.S"), "a.example.com");
    assert_eq!(host_of("https://[::1]:443/pkg.S"), "::1");
    assert_eq!(host_of("https://[::1]/pkg.S"), "::1");
    assert_eq!(host_of("https://h:port/pkg.S"), "h:port");
    assert_eq!(host_of("no-scheme/x"), "no-scheme");
    for good in ["a@b.c", "sa@p.iam.gserviceaccount.com", "a@b.c.d"] {
        assert!(is_valid_email(good), "{good}");
    }
    for bad in [
        "", "ab.c", "@b.c", "a@", "a@b@c.d", "a@bc", "a@.bc", "a@bc.", "a@.",
    ] {
        assert!(!is_valid_email(bad), "{bad}");
    }
    assert_eq!(
        service_account_url("https://iam", "sa@p.iam"),
        "https://iam/v1/projects/-/serviceAccounts/sa@p.iam/allowedLocations"
    );
}

#[test]
fn create_follows_the_variable() {
    let on = env(&[(ENV, "true")]);
    assert!(Rab::create("https://iam/x", &env(&[]), HttpClient::default()).is_none());
    assert!(Rab::create("https://iam/x", &on, HttpClient::default()).is_some());
    assert!(Rab::create("https://bad host/", &on, HttpClient::default()).is_none());
    let server = Ok("http://127.0.0.1:1".parse().unwrap());
    assert!(EmailRab::create(server.clone(), HttpClient::default(), &env(&[])).is_none());
    assert!(EmailRab::create(server, HttpClient::default(), &on).is_some());
}

#[test]
fn a_lookup_is_cached_and_sent_on_later_calls() {
    rt::test(|| async {
        let server = iam(200, LOCATIONS).await;
        let rab = Rab::new(server.uri(), HttpClient::default());
        assert!(format!("{rab:?}").contains("Rab"));
        // The first call starts the lookup and doesn't wait for it.
        assert_eq!(allowed(&rab, URL), None);
        eventually(|| !rab.pending().0).await;
        assert_eq!(allowed(&rab, URL).as_deref(), Some("0xA30"));
        assert_eq!(allowed(&rab.clone(), URL).as_deref(), Some("0xA30"));
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].header("authorization"), Some("Bearer tok"));
        // Regional endpoints get no header and start no lookup.
        assert_eq!(
            allowed(&rab, "https://pubsub.us-east1.rep.googleapis.com/x.S"),
            None
        );
        assert_eq!(allowed(&rab, "https://rep.googleapis.com:443/x.S"), None);
        assert_eq!(server.requests().len(), 1);
    });
}

#[test]
fn a_boundary_near_expiry_is_looked_up_again_and_still_sent() {
    rt::test(|| async {
        let server = iam(200, LOCATIONS).await;
        let rab = Rab::new(server.uri(), HttpClient::default());
        // Within the hour of grace: served, and looked up again once.
        rab.set_cache("0xOLD", rt::now() + Duration::from_secs(1800));
        assert_eq!(allowed(&rab, URL).as_deref(), Some("0xOLD"));
        assert_eq!(allowed(&rab, URL).as_deref(), Some("0xOLD"));
        eventually(|| !rab.pending().0).await;
        assert_eq!(server.requests().len(), 1);
        assert_eq!(allowed(&rab, URL).as_deref(), Some("0xA30"));
        // Expired: not sent, and looked up again.
        rab.set_cache("0xGONE", rt::now());
        assert_eq!(allowed(&rab, URL), None);
        eventually(|| !rab.pending().0).await;
        assert_eq!(server.requests().len(), 2);
    });
}

#[test]
fn failed_lookups_back_off() {
    rt::test(|| async {
        for (status, body) in [
            (200, "not json"),
            (200, r#"{"locations":[]}"#),
            (200, r#"{"encodedLocations":""}"#),
            (200, r#"{"encodedLocations":7}"#),
            (200, r#"{"encodedLocations":"a\nb"}"#),
            (403, "denied"),
        ] {
            let server = iam(status, body).await;
            let rab = Rab::new(server.uri(), HttpClient::default());
            assert_eq!(allowed(&rab, URL), None);
            eventually(|| !rab.pending().0).await;
            let (_, next) = rab.pending();
            let delay = next.expect("a backoff") - rt::now();
            assert!(delay <= Duration::from_millis(1200), "{body}: {delay:?}");
            // Within the backoff: no new lookup.
            assert_eq!(allowed(&rab, URL), None);
            assert_eq!(server.requests().len(), 1, "{body}");
        }
        // After it, the next call looks up again, and the next delay doubles.
        let rab = Rab::new(closed_uri().await, HttpClient::default());
        allowed(&rab, URL);
        eventually(|| !rab.pending().0).await;
        rt::sleep(Duration::from_millis(1300)).await;
        allowed(&rab, URL);
        assert!(rab.pending().0);
        eventually(|| !rab.pending().0).await;
        let delay = rab.pending().1.unwrap() - rt::now();
        assert!(delay >= Duration::from_millis(1500), "{delay:?}");
    });
}

/// A fake metadata server: the default service account's `email`, and
/// tokens.
async fn metadata(email: &'static [u8]) -> FakeServer {
    FakeServer::start(move |r| match r.path.as_str() {
        "/computeMetadata/v1/instance/service-accounts/default/email" => {
            let mut response =
                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", email.len()).into_bytes();
            response.extend_from_slice(email);
            Some(response)
        }
        "/computeMetadata/v1/instance/service-accounts/default/token" => {
            Some(reply(200, &[], TOKEN))
        }
        _ => Some(reply(404, &[], "")),
    })
    .await
}

#[test]
fn compute_engine_looks_up_its_email_first() {
    rt::test(|| async {
        let iam = iam(200, LOCATIONS).await;
        let metadata = metadata(b"sa@proj.iam.gserviceaccount.com\n").await;
        let iam_base = iam.uri().to_string().trim_end_matches('/').to_owned();
        let rab = EmailRab::new(Ok(metadata.uri()), HttpClient::default(), iam_base);
        assert!(format!("{rab:?}").contains("EmailRab"));
        let creds = ComputeEngineCredentials::with_rab(
            Ok(metadata.uri()),
            HttpClient::default(),
            Some(rab.clone()),
        );
        // The token fetch starts the email lookup; nothing is sent yet.
        let first = creds.header(URL).await.unwrap();
        assert!(first.get("x-allowed-locations").is_none());
        eventually(|| rab.state() == "ready").await;
        // The next call starts the boundary lookup, a later one sends it.
        creds.header(URL).await.unwrap();
        eventually(|| !iam.requests().is_empty()).await;
        let mut sent = None;
        eventually(|| {
            sent = allowed_now(&creds);
            sent.is_some()
        })
        .await;
        assert_eq!(sent.as_deref(), Some("0xA30"));
        let lookup = &iam.requests()[0];
        assert_eq!(
            lookup.path,
            "/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com/allowedLocations"
        );
        assert_eq!(lookup.header("authorization"), Some("Bearer at"));
        // Starting again once ready does nothing.
        rab.start();
        assert_eq!(rab.state(), "ready");
    });
}

/// The `x-allowed-locations` a call through `creds` would carry now.
fn allowed_now(creds: &ComputeEngineCredentials) -> Option<String> {
    let token = "Bearer at".parse().unwrap();
    let mut metadata = MetadataMap::new();
    if let Some(rab) = creds.rab_for_tests() {
        rab.apply(&token, URL, &mut metadata);
    }
    metadata
        .get("x-allowed-locations")
        .map(|v| v.to_str().unwrap().to_owned())
}

#[test]
fn email_lookups_that_fail_or_find_no_email() {
    rt::test(|| async {
        for (email, state) in [
            (&b"principal://pool/subject"[..], "disabled"),
            (&b"\xff"[..], "backoff"),
        ] {
            let metadata = FakeServer::start(move |_| {
                let mut response =
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", email.len())
                        .into_bytes();
                response.extend_from_slice(email);
                Some(response)
            })
            .await;
            let rab = EmailRab::new(
                Ok(metadata.uri()),
                HttpClient::default(),
                "https://iam".to_owned(),
            );
            assert_eq!(rab.state(), "idle");
            rab.start();
            assert_eq!(rab.state(), "fetching");
            rab.start();
            eventually(|| rab.state() != "fetching").await;
            assert_eq!(rab.state(), state);
            let mut headers = MetadataMap::new();
            rab.apply(&token(), URL, &mut headers);
            assert!(headers.is_empty());
        }
        // An unreachable metadata server: back off, then try again.
        let rab = EmailRab::new(
            Ok(closed_uri().await),
            HttpClient::default(),
            "https://iam".to_owned(),
        );
        rab.start();
        eventually(|| rab.state() == "backoff").await;
        rab.start();
        assert_eq!(rab.state(), "backoff");
        rt::sleep(Duration::from_millis(1300)).await;
        rab.start();
        assert_eq!(rab.state(), "fetching");
        eventually(|| rab.state() == "backoff").await;
        // An email that makes no URL.
        let metadata = metadata(b"a b@c.d").await;
        let rab = EmailRab::new(
            Ok(metadata.uri()),
            HttpClient::default(),
            "https://iam".to_owned(),
        );
        rab.start();
        eventually(|| rab.state() != "fetching").await;
        assert_eq!(rab.state(), "disabled");
    });
}

#[test]
fn service_account_jwts_send_the_boundary() {
    rt::test(|| async {
        let iam = iam(200, LOCATIONS).await;
        let rab = Rab::new(iam.uri(), HttpClient::default());
        let creds = ServiceAccountJwtAccessCredentials::from_json(service_account_json())
            .unwrap()
            .rab(Some(rab.clone()));
        assert!(
            creds
                .header(URL)
                .unwrap()
                .get("x-allowed-locations")
                .is_none()
        );
        eventually(|| !rab.pending().0).await;
        let metadata = creds.header(URL).unwrap();
        assert_eq!(metadata.get("x-allowed-locations").unwrap(), "0xA30");
        let jwt = iam.requests()[0]
            .header("authorization")
            .unwrap()
            .to_owned();
        assert!(jwt.starts_with("Bearer ey"), "{jwt}");
        // Off by default (the variable is unset in tests).
        let plain = ServiceAccountJwtAccessCredentials::from_json(service_account_json()).unwrap();
        assert!(
            plain
                .header(URL)
                .unwrap()
                .get("x-allowed-locations")
                .is_none()
        );
    });
}

fn external(audience: &str, impersonation: Option<&str>) -> Value {
    let mut json = json!({
        "type": "external_account",
        "audience": audience,
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "credential_source": {"file": "/t"},
    });
    if let Some(url) = impersonation {
        json["service_account_impersonation_url"] = json!(url);
    }
    json
}

#[test]
fn external_accounts_look_up_their_identity() {
    const WORKLOAD: &str = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/prov";
    const WORKFORCE: &str =
        "//iam.googleapis.com/locations/global/workforcePools/wf/providers/prov";
    let url = |json: Value| {
        let config = crate::external::parse_for_tests(json.to_string().as_bytes());
        rab_url(&config, "https://iam")
    };
    let impersonate = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@p.iam.gserviceaccount.com:generateAccessToken";
    assert_eq!(
        url(external(WORKLOAD, Some(impersonate))).as_deref(),
        Some(
            "https://iam/v1/projects/-/serviceAccounts/sa@p.iam.gserviceaccount.com/allowedLocations"
        )
    );
    assert_eq!(
        url(external(WORKFORCE, None)).as_deref(),
        Some("https://iam/v1/locations/global/workforcePools/wf/allowedLocations")
    );
    assert_eq!(
        url(external(WORKLOAD, None)).as_deref(),
        Some(
            "https://iam/v1/projects/123/locations/global/workloadIdentityPools/pool/allowedLocations"
        )
    );
    // An impersonation URL without an email falls back to the pool.
    assert_eq!(
        url(external(
            WORKFORCE,
            Some("https://x/serviceAccounts/:generateAccessToken")
        ))
        .as_deref(),
        Some("https://iam/v1/locations/global/workforcePools/wf/allowedLocations")
    );
    assert_eq!(url(external("//other", Some("https://x/no-email"))), None);
    // Audience matching, exactly as C++.
    assert_eq!(workforce_pool_id(WORKFORCE), Some("wf"));
    assert_eq!(
        workforce_pool_id("//iam.googleapis.com/locations/global/workforcePools/wf"),
        Some("wf")
    );
    assert_eq!(
        workforce_pool_id("//iam.googleapis.com/locations//workforcePools/wf/providers/"),
        Some("wf")
    );
    assert_eq!(
        workforce_pool_id("//iam.googleapis.com/locations/a/b/workforcePools/wf/providers/p"),
        None
    );
    assert_eq!(
        workforce_pool_id("//iam.googleapis.com/locations/global/workforcePools//providers/p"),
        None
    );
    assert_eq!(
        workforce_pool_id("//iam.googleapis.com/locations/global/x/y"),
        None
    );
    assert_eq!(
        workforce_pool_id("//iam.googleapis.com/locations/global"),
        None
    );
    assert_eq!(workforce_pool_id("//iam.googleapis.com/projects/1"), None);
    assert_eq!(workforce_pool_id("//other"), None);
    assert_eq!(workload_pool(WORKLOAD), Some(("123", "pool")));
    assert_eq!(
        workload_pool(
            "//iam.googleapis.com/projects//locations/global/workloadIdentityPools/p/providers/q"
        ),
        None
    );
    assert_eq!(
        workload_pool(
            "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools//providers/q"
        ),
        None
    );
    assert_eq!(
        workload_pool("//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p"),
        None
    );
    assert_eq!(
        workload_pool(
            "//iam.googleapis.com/projects/1/locations/us/workloadIdentityPools/p/providers/q"
        ),
        None
    );
    assert_eq!(workload_pool("//other"), None);
}

#[test]
fn external_accounts_send_the_boundary() {
    rt::test(|| async {
        let sts = FakeServer::json(200, TOKEN).await;
        let iam = iam(200, LOCATIONS).await;
        let subject = temp_file("subject", "t");
        let mut json = external(
            "//iam.googleapis.com/locations/global/workforcePools/wf/providers/p",
            None,
        );
        json["token_url"] = json!(sts.uri().to_string());
        json["credential_source"] = json!({"file": subject});
        let on: SharedEnv = Arc::new(env(&[(ENV, "true")]));
        let creds = ExternalAccountCredentials::from_json(json.to_string()).unwrap();
        assert_eq!(creds.rab_uri_for_tests(), None);
        // The variable turns it on, for the pool's boundary.
        let creds = creds.env(on);
        assert_eq!(
            creds.rab_uri_for_tests().as_deref(),
            Some(
                "https://iamcredentials.googleapis.com/v1/locations/global/workforcePools/wf/allowedLocations"
            )
        );
        // Against the fake IAM service:
        let rab = Rab::new(iam.uri(), HttpClient::default());
        let creds = creds.rab(Some(rab.clone()));
        assert!(
            creds
                .header(URL)
                .await
                .unwrap()
                .get("x-allowed-locations")
                .is_none()
        );
        eventually(|| !rab.pending().0).await;
        let metadata = creds.header(URL).await.unwrap();
        assert_eq!(metadata.get("x-allowed-locations").unwrap(), "0xA30");
        assert_eq!(iam.requests()[0].header("authorization"), Some("Bearer at"));
    });
}
