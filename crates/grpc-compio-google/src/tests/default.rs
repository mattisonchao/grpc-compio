//! Application default credentials: the order stages are tried in.

use std::path::PathBuf;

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
        let external = temp_file("ext.json", r#"{"type":"external_account"}"#);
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
        assert!(matches!(error, CredentialsError::UnsupportedType(t) if t == "external_account"));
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
