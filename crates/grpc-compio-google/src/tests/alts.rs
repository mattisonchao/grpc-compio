//! Default credentials with the `alts` feature: ALTS for marked backends on
//! Google Cloud, and hard-bound Compute Engine tokens over ALTS.

use grpc_compio::rt;

use super::fake::{FakeServer, env, reply, service_account_json, temp_file};
use crate::{CredentialsSource, DefaultCredentials, DefaultCredentialsBuilder};

const URL: &str = "https://pubsub.googleapis.com/google.pubsub.v1.Publisher";

/// A fake metadata server: answers the probe as Google's, and gives a
/// different token for ALTS-bound requests.
async fn metadata() -> FakeServer {
    FakeServer::start(|r| match r.path.as_str() {
        "/" => Some(reply(200, &[("Metadata-Flavor", "Google")], "")),
        "/computeMetadata/v1/instance/service-accounts/default/token" => Some(reply(
            200,
            &[],
            r#"{"access_token":"tls","expires_in":3600}"#,
        )),
        "/computeMetadata/v1/instance/service-accounts/default/token?transport=alts" => Some(
            reply(200, &[], r#"{"access_token":"alts","expires_in":3600}"#),
        ),
        _ => Some(reply(404, &[], "")),
    })
    .await
}

fn gce(server: &FakeServer) -> DefaultCredentialsBuilder {
    DefaultCredentials::builder()
        .credentials_file(None)
        .well_known_file(None)
        .metadata_server(server.uri())
}

async fn authorization(creds: &DefaultCredentials, alts: bool) -> String {
    let metadata = creds.header_for(URL, alts).await.unwrap();
    metadata
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

#[test]
fn alts_connections_get_hard_bound_compute_engine_tokens() {
    rt::test(|| async {
        let server = metadata().await;
        let creds = gce(&server)
            .alts_call_credentials(true)
            .build_with(&env(&[]))
            .await
            .unwrap();
        assert_eq!(creds.source(), &CredentialsSource::MetadataServer);
        assert_eq!(authorization(&creds, true).await, "Bearer alts");
        assert_eq!(authorization(&creds, false).await, "Bearer tls");
        assert!(
            server
                .requests()
                .iter()
                .any(|r| r.path.ends_with("?transport=alts"))
        );
        // Off by default: one token for every connection.
        let plain = gce(&server).build_with(&env(&[])).await.unwrap();
        assert_eq!(authorization(&plain, true).await, "Bearer tls");
    });
}

#[test]
fn only_compute_engine_credentials_are_hard_bound() {
    rt::test(|| async {
        let file = temp_file("sa.json", service_account_json());
        let creds = DefaultCredentials::builder()
            .credentials_file(file)
            .alts_call_credentials(true)
            .build_with(&env(&[]))
            .await
            .unwrap();
        // A service account file: the same JWT over ALTS as over TLS.
        let over_alts = authorization(&creds, true).await;
        assert!(over_alts.starts_with("Bearer ey"), "{over_alts}");
        assert_eq!(over_alts, authorization(&creds, false).await);
    });
}

#[test]
fn channel_credentials_add_alts_on_google_cloud_only() {
    rt::test(|| async {
        let server = metadata().await;
        for on in [true, false] {
            let creds = gce(&server)
                .on_google_cloud_for_tests(on)
                .build_with(&env(&[]))
                .await
                .unwrap();
            let channel = format!("{:?}", creds.channel_credentials());
            assert!(channel.contains("Tls"), "{channel}");
            assert_eq!(channel.contains("Alts"), on, "{channel}");
        }
    });
}
