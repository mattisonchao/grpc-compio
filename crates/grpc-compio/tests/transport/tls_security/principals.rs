//! Composite credentials, and authorization by the principal in the client certificate.

use super::*;

// --- Composite credentials --------------------------------------------------

#[test]
fn tls_with_a_bearer_token() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(pki.server.identity()))
                    .unwrap(),
            )
            .await;
            let tls = ClientTlsConfig::new().ca_certificate(pki.ca());
            let credentials = ChannelCredentials::tls(tls)
                .call_credentials(BearerToken::new("t0ken").unwrap())
                .call_credentials(BearerToken::new("second").unwrap());
            let channel = endpoint(server.addr)
                .credentials(credentials)
                .unwrap()
                .connect_lazy();
            let reply = whoami(channel).await.unwrap();
            assert_eq!(reply.auth, "tls/privacy");
            assert_eq!(reply.authorization, ["Bearer t0ken", "Bearer second"]);
            server.shutdown().await;
        }
    });
}

#[test]
fn insecure_credentials_replace_tls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(pki.server.identity()))
                    .unwrap(),
            )
            .await;
            // A plaintext channel to a TLS server: the token is never sent.
            let channel = endpoint(server.addr)
                .tls_config(ClientTlsConfig::new().ca_certificate(pki.ca()))
                .unwrap()
                .credentials(
                    ChannelCredentials::insecure().call_credentials(BearerToken::new("t").unwrap()),
                )
                .unwrap()
                .connect_lazy();
            let err = whoami(channel).await.unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
            server.shutdown().await;
        }
    });
}

// --- Authorization by principal ---------------------------------------------

const POLICY: &str = r#"{
  "name": "principals",
  "deny_rules": [
    { "name": "no-user-writes", "source": { "principals": ["spiffe://test.example/user"] },
      "request": { "paths": ["/test.Whoami/Put"] } }
  ],
  "allow_rules": [
    { "name": "spiffe", "source": { "principals": ["spiffe://test.example/*"] } },
    { "name": "anonymous-get", "source": { "principals": [""] },
      "request": { "paths": ["/test.Whoami/Get"] } },
    { "name": "by-subject", "source": { "principals": ["CN=admin"] },
      "request": { "paths": ["/test.Whoami/Admin"] } }
  ]
}"#;

#[test]
fn principals_come_from_the_client_certificate() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let tls = ServerTlsConfig::new()
                .identity(pki.server.identity())
                .client_ca_root(pki.ca())
                .client_auth_optional(true);
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(tls)
                    .unwrap()
                    .authorization_policy(AuthorizationPolicy::from_json(POLICY).unwrap()),
            )
            .await;
            let base = ClientTlsConfig::new().ca_certificate(pki.ca());
            let admin = tls_channel(server.addr, base.clone().identity(pki.admin.identity()));
            let user = tls_channel(server.addr, base.clone().identity(pki.user.identity()));
            let anonymous = tls_channel(server.addr, base);
            // The whoami service answers any method.
            assert_eq!(call(admin.clone(), "/test.Whoami/Put").await, Code::Ok);
            assert_eq!(call(admin.clone(), "/test.Whoami/Admin").await, Code::Ok);
            assert_eq!(call(user.clone(), "/test.Whoami/Get").await, Code::Ok);
            assert_eq!(
                call(user.clone(), "/test.Whoami/Put").await,
                Code::PermissionDenied
            );
            // No certificate: only the empty principal.
            assert_eq!(call(anonymous.clone(), "/test.Whoami/Get").await, Code::Ok);
            assert_eq!(
                call(anonymous.clone(), "/test.Whoami/Put").await,
                Code::PermissionDenied
            );
            assert_eq!(
                call(anonymous, "/test.Whoami/Admin").await,
                Code::PermissionDenied
            );
            server.shutdown().await;
        }
    });
}

/// Audit loggers (gRFC A59) see each decision with the client's SPIFFE ID
/// from its certificate, and no principal without one.
#[test]
fn audit_loggers_see_the_spiffe_id() {
    use grpc_compio::authz::{AuditCondition, AuditContext, AuditLogger};
    use std::sync::Mutex;

    type Entries = Arc<Mutex<Vec<(String, Option<String>, Option<String>, bool)>>>;
    #[derive(Clone, Default)]
    struct Recorder(Entries);
    impl AuditLogger for Recorder {
        fn log(&self, c: &AuditContext<'_>) {
            self.0.lock().unwrap().push((
                c.rpc_method().to_owned(),
                c.principal().map(str::to_owned),
                c.matched_rule().map(str::to_owned),
                c.is_authorized(),
            ));
        }
    }

    let pki = Pki::new();
    let recorder = Recorder::default();
    rt::test(|| {
        let (pki, recorder) = (pki.clone(), recorder.clone());
        async move {
            recorder.0.lock().unwrap().clear();
            let tls = ServerTlsConfig::new()
                .identity(pki.server.identity())
                .client_ca_root(pki.ca())
                .client_auth_optional(true);
            let policy = AuthorizationPolicy::from_json(POLICY)
                .unwrap()
                .audit_condition(AuditCondition::OnDenyAndAllow)
                .audit_logger(recorder.clone());
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(tls)
                    .unwrap()
                    .authorization_policy(policy),
            )
            .await;
            let base = ClientTlsConfig::new().ca_certificate(pki.ca());
            let user = tls_channel(server.addr, base.clone().identity(pki.user.identity()));
            let anonymous = tls_channel(server.addr, base);
            assert_eq!(call(user.clone(), "/test.Whoami/Get").await, Code::Ok);
            assert_eq!(call(user, "/test.Whoami/Put").await, Code::PermissionDenied);
            assert_eq!(
                call(anonymous, "/test.Whoami/Admin").await,
                Code::PermissionDenied
            );
            server.shutdown().await;
            let user_id = Some("spiffe://test.example/user".to_owned());
            assert_eq!(
                *recorder.0.lock().unwrap(),
                [
                    (
                        "/test.Whoami/Get".to_owned(),
                        user_id.clone(),
                        Some("spiffe".to_owned()),
                        true
                    ),
                    (
                        "/test.Whoami/Put".to_owned(),
                        user_id,
                        Some("no-user-writes".to_owned()),
                        false
                    ),
                    ("/test.Whoami/Admin".to_owned(), None, None, false),
                ]
            );
        }
    });
}
