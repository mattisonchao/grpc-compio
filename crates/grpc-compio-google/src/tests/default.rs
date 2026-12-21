//! Application default credentials: the order stages are tried in.

use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use std::thread::ThreadId;

use grpc_compio::rt;

use super::fake::{
    AUTHORIZED_USER, FakeServer, closed_uri, env, reply, service_account_json, temp_file,
};
use crate::default::well_known_path;
use crate::{CredentialsError, CredentialsSource, DefaultCredentials};

const TOKEN: &str = r#"{"access_token":"gce","expires_in":3600}"#;

/// A metadata server answering as Google's.
async fn metadata_server() -> FakeServer {
    FakeServer::start(|_| Some(reply(200, &[("Metadata-Flavor", "Google")], TOKEN))).await
}

fn no_files() -> crate::DefaultCredentialsBuilder {
    DefaultCredentials::builder()
        .credentials_file(None)
        .well_known_file(None)
}

#[test]
fn the_environment_file_comes_first() {
    rt::test(|| async {
        let file = temp_file("sa.json", service_account_json());
        let path = file.to_str().unwrap();
        let creds = DefaultCredentials::builder()
            .well_known_file(temp_file("user.json", AUTHORIZED_USER))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[("GOOGLE_APPLICATION_CREDENTIALS", path)]))
            .await
            .unwrap();
        assert_eq!(
            creds.source(),
            &CredentialsSource::EnvironmentFile(file.clone())
        );
        let metadata = creds.header("https://a/x.A").await.unwrap();
        assert!(
            metadata
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("Bearer ey")
        );
        // credentials_file overrides the variable.
        let user = temp_file("user.json", AUTHORIZED_USER);
        let creds = DefaultCredentials::builder()
            .credentials_file(user.clone())
            .build_with(&env(&[("GOOGLE_APPLICATION_CREDENTIALS", path)]))
            .await
            .unwrap();
        assert_eq!(creds.source(), &CredentialsSource::EnvironmentFile(user));
        assert!(format!("{creds:?}").contains("RefreshToken"));
    });
}

#[test]
fn the_well_known_file_comes_second() {
    rt::test(|| async {
        let home = temp_file("placeholder", "");
        let home = home.parent().unwrap();
        let home_env = env(&[
            ("HOME", home.to_str().unwrap()),
            ("APPDATA", home.to_str().unwrap()),
        ]);
        let expected = well_known_path(&home_env).unwrap();
        if cfg!(not(windows)) {
            let gcloud = home.join(".config").join("gcloud");
            assert_eq!(
                expected,
                gcloud.join("application_default_credentials.json")
            );
        }
        rt::on_the_real_disk(|| {
            std::fs::create_dir_all(expected.parent().unwrap()).unwrap();
            std::fs::write(&expected, AUTHORIZED_USER).unwrap();
        });
        let creds = DefaultCredentials::builder()
            .credentials_file(None)
            .metadata_server(closed_uri().await)
            .build_with(&home_env)
            .await
            .unwrap();
        assert_eq!(creds.source(), &CredentialsSource::WellKnownFile(expected));
        assert_eq!(well_known_path(&env(&[])), None);
    });
}

#[test]
fn the_metadata_server_comes_last() {
    rt::test(|| async {
        let server = metadata_server().await;
        let creds = DefaultCredentials::builder()
            .credentials_file(None)
            .well_known_file(PathBuf::from("/no/such/file.json"))
            .metadata_server(server.uri())
            .build_with(&env(&[]))
            .await
            .unwrap();
        assert_eq!(creds.source(), &CredentialsSource::MetadataServer);
        let metadata = creds.clone().header("https://a/x.A").await.unwrap();
        assert_eq!(metadata.get("authorization").unwrap(), "Bearer gce");
        let requests = server.requests();
        assert_eq!(requests[0].path, "/");
        assert_eq!(requests[0].header("metadata-flavor"), Some("Google"));
        // GCE_METADATA_HOST names it too.
        let host = server.uri().authority().unwrap().to_string();
        let creds = no_files()
            .build_with(&env(&[("GCE_METADATA_HOST", &host)]))
            .await
            .unwrap();
        assert_eq!(creds.source(), &CredentialsSource::MetadataServer);
    });
}

#[test]
fn nothing_found() {
    rt::test(|| async {
        let not_google = FakeServer::json(200, "{}").await;
        let error = no_files()
            .metadata_server(not_google.uri())
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::NotFound));
        let error = no_files()
            .build_with(&env(&[("GCE_METADATA_HOST", "bad host")]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::NotFound));
        let error = no_files()
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::NotFound));
    });
}

#[test]
fn a_bad_file_falls_through_and_its_error_is_kept() {
    rt::test(|| async {
        let external = temp_file("ext.json", r#"{"type":"impersonated_service_account"}"#);
        // Falls through to the metadata server, as in C++.
        let server = metadata_server().await;
        let creds = DefaultCredentials::builder()
            .credentials_file(external.clone())
            .well_known_file(None)
            .metadata_server(server.uri())
            .build_with(&env(&[]))
            .await
            .unwrap();
        assert_eq!(creds.source(), &CredentialsSource::MetadataServer);
        // With nothing else, the first file's error is returned.
        let error = DefaultCredentials::builder()
            .credentials_file(external)
            .well_known_file(temp_file("bad.json", "{"))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(
            matches!(error, CredentialsError::UnsupportedType(t) if t == "impersonated_service_account")
        );
        let error = DefaultCredentials::builder()
            .credentials_file(PathBuf::from("/no/such/file.json"))
            .well_known_file(temp_file("bad.json", r#"{"type":"service_account"}"#))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::Io { .. }));
        let error = no_files()
            .well_known_file(temp_file("bad.json", r#"{"type":"service_account"}"#))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::MissingField(_)));
    });
}

#[test]
fn channel_credentials_are_tls_with_the_call_credentials() {
    rt::test(|| async {
        let creds = DefaultCredentials::builder()
            .credentials_file(temp_file("sa.json", service_account_json()))
            .build_with(&env(&[]))
            .await
            .unwrap();
        let channel = format!("{:?}", creds.channel_credentials());
        assert!(channel.contains("Tls"), "{channel}");
    });
}

/// A credentials file whose `type` isn't a string, or an `authorized_user`
/// file without its secrets, falls through, and its error is returned.
#[test]
fn a_file_with_a_bad_type_or_missing_secrets_fails_with_its_error() {
    rt::test(|| async {
        let not_a_string = no_files()
            .credentials_file(temp_file("type.json", r#"{"type":7}"#))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert_eq!(
            not_a_string.to_string(),
            "invalid credentials JSON: type is not a string"
        );
        let no_secrets = no_files()
            .credentials_file(temp_file("user.json", r#"{"type":"authorized_user"}"#))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(
            no_secrets,
            CredentialsError::MissingField("client_id")
        ));
    });
}

/// A metadata server URI without a scheme can't be probed: nothing is found.
#[test]
fn a_metadata_server_without_a_scheme_is_not_probed() {
    rt::test(|| async {
        let error = no_files()
            .metadata_server(http::Uri::from_static("metadata.example:8080"))
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::NotFound));
    });
}

/// With a subscriber listening, the failures on the way are logged: a bad
/// credentials file, a bad well-known file, no metadata server, and a token
/// fetch that fails.
#[test]
fn failures_are_logged() {
    let before = logged().len();
    rt::test(|| async {
        let error = DefaultCredentials::builder()
            .credentials_file(temp_file("bad.json", "{"))
            .well_known_file(temp_file("bad.json", "["))
            .metadata_server(closed_uri().await)
            .build_with(&env(&[]))
            .await
            .unwrap_err();
        assert!(matches!(error, CredentialsError::InvalidJson { .. }));
        let gce = crate::ComputeEngineCredentials::new().metadata_server(closed_uri().await);
        assert!(gce.header("https://a/x.A").await.is_err());
    });
    let log = logged()[before..].join("\n");
    for expected in [
        "GOOGLE_APPLICATION_CREDENTIALS: invalid credentials JSON",
        "gcloud's credentials file: invalid credentials JSON",
        "no GCE metadata server: ",
        "fetching a Google token failed: ",
    ] {
        assert!(log.contains(expected), "{expected:?} not in:\n{log}");
    }
}

/// Every event this test binary logs, with the thread that logged it.
type Log = Mutex<Vec<(ThreadId, String)>>;

/// The events this thread logged. The first call installs the subscriber
/// for the whole binary: a thread's own default would race the interest
/// other threads' callsites cache.
fn logged() -> Vec<String> {
    static LOG: OnceLock<&'static Log> = OnceLock::new();
    let log = LOG.get_or_init(|| {
        let log: &'static Log = Box::leak(Box::default());
        tracing::subscriber::set_global_default(Everything(log)).unwrap();
        log
    });
    let me = std::thread::current().id();
    log.lock()
        .unwrap()
        .iter()
        .filter(|(thread, _)| *thread == me)
        .map(|(_, text)| text.clone())
        .collect()
}

/// A subscriber that takes every event and keeps its formatted fields.
struct Everything(&'static Log);

impl tracing::Subscriber for Everything {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        let me = std::thread::current().id();
        self.0.lock().unwrap().push((me, fields.0));
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// An event's fields, formatted.
struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.0, "{value:?}");
    }
}

/// `new` looks where `builder().build()` does, in the real environment: both
/// find the same credentials, or both fail the same way.
#[test]
fn new_is_the_default_builder() {
    rt::test(|| async {
        let new = DefaultCredentials::new().await;
        let built = DefaultCredentials::builder().build().await;
        match (new, built) {
            (Ok(new), Ok(built)) => assert_eq!(new.source(), built.source()),
            (Err(new), Err(built)) => assert_eq!(new.to_string(), built.to_string()),
            _ => panic!("new and builder().build() disagree"),
        }
    });
}

/// An `authorized_user` file's credentials exchange its refresh token for
/// the header, at the token endpoint the test points them to.
#[test]
fn an_authorized_user_file_exchanges_its_refresh_token() {
    rt::test(|| async {
        let server = FakeServer::json(200, TOKEN).await;
        let creds = no_files()
            .credentials_file(temp_file("user.json", AUTHORIZED_USER))
            .token_uri(format!("{}token", server.uri()).parse().unwrap())
            .build_with(&env(&[]))
            .await
            .unwrap();
        assert!(matches!(
            creds.source(),
            CredentialsSource::EnvironmentFile(_)
        ));
        let header = creds.header("https://svc.example.com/").await.unwrap();
        let authorization = header.get("authorization").unwrap().to_str().unwrap();
        assert_eq!(authorization, "Bearer gce");
        let requests = server.requests();
        assert_eq!(requests[0].path, "/token");
        assert!(
            requests[0].body.contains("refresh_token=rtoken"),
            "{}",
            requests[0].body
        );
    });
}
