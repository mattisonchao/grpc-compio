//! Security over TLS: composite credentials (TLS with call credentials),
//! authorization by principal, and certificates replaced at runtime under load.
//! Certificates are made at test time.

use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use grpc_compio::authz::AuthorizationPolicy;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{AuthType, BearerToken, ChannelCredentials, SecurityLevel};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{
    Certificate, CertificateStore, ClientTlsConfig, Identity, KeyMaterial, PemFileWatcher,
    ServerTlsConfig,
};
use grpc_compio::{Code, Request, Response, Status};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, PKCS_ED25519,
    SanType,
};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

// --- Certificates -----------------------------------------------------------

/// A certificate and its key, in PEM.
#[derive(Clone)]
struct Pem {
    cert: String,
    key: String,
}

impl Pem {
    fn identity(&self) -> Identity {
        Identity::from_pem(&self.cert, &self.key)
    }

    fn der(&self) -> Vec<u8> {
        CertificateDer::from_pem_slice(self.cert.as_bytes())
            .unwrap()
            .to_vec()
    }
}

/// A CA and what it signed: a server certificate, and client certificates
/// with SPIFFE IDs. Ed25519 keys, so handshakes replay exactly by seed.
#[derive(Clone)]
struct Pki {
    ca: String,
    server: Pem,
    admin: Pem,
    user: Pem,
}

fn key() -> KeyPair {
    KeyPair::generate_for(&PKCS_ED25519).unwrap()
}

fn leaf(ca: &CertifiedIssuer<'static, KeyPair>, dns: &[&str], uri: Option<&str>, cn: &str) -> Pem {
    let mut params =
        CertificateParams::new(dns.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    if let Some(uri) = uri {
        params
            .subject_alt_names
            .push(SanType::URI(uri.try_into().unwrap()));
    }
    params.distinguished_name.push(DnType::CommonName, cn);
    let key = key();
    let cert = params.signed_by(&key, ca).unwrap();
    Pem {
        cert: cert.pem(),
        key: key.serialize_pem(),
    }
}

impl Pki {
    fn new() -> Pki {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, format!("test CA {n}"));
        let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
        Pki {
            ca: ca.pem(),
            server: leaf(&ca, &["localhost", "127.0.0.1"], None, "server"),
            admin: leaf(&ca, &[], Some("spiffe://test.example/admin"), "admin"),
            user: leaf(&ca, &[], Some("spiffe://test.example/user"), "user"),
        }
    }

    fn ca(&self) -> Certificate {
        Certificate::from_pem(&self.ca)
    }
}

// --- The service ------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    /// `<auth type>/<security level>`.
    #[prost(string, tag = "1")]
    auth: String,
    /// The `authorization` metadata.
    #[prost(string, repeated, tag = "2")]
    authorization: Vec<String>,
    /// The client's leaf certificate, DER; empty without one.
    #[prost(bytes = "vec", tag = "3")]
    peer_cert: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

type Codec = ProstCodec<Empty, Reply>;

struct Whoami;

impl NamedService for Whoami {
    const NAME: &'static str = "test.Whoami";
}

impl Service for Whoami {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Reply, Empty>::default())
            .unary(call, |req: Request<Empty>| async move {
                let auth = req.auth_info().unwrap();
                let auth = match (auth.auth_type(), auth.security_level()) {
                    (AuthType::Tls, SecurityLevel::PrivacyAndIntegrity) => "tls/privacy",
                    (AuthType::Insecure, SecurityLevel::NoSecurity) => "insecure/none",
                    other => panic!("unexpected security: {other:?}"),
                };
                let authorization = req
                    .metadata()
                    .get_all("authorization")
                    .iter()
                    .map(|v| v.to_str().unwrap().to_owned())
                    .collect();
                let peer_cert = req
                    .peer_certs()
                    .and_then(|chain| chain.first().map(|c| c.to_vec()))
                    .unwrap_or_default();
                Ok(Response::new(Reply {
                    auth: auth.to_owned(),
                    authorization,
                    peer_cert,
                }))
            })
            .await
    }
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("https://{addr}")).unwrap()
}

fn tls_channel(addr: SocketAddr, tls: ClientTlsConfig) -> Channel {
    endpoint(addr).tls_config(tls).unwrap().connect_lazy()
}

async fn whoami(channel: Channel) -> Result<Reply, Status> {
    Client::new(channel)
        .unary(Request::new(Empty {}), "/test.Whoami/Get", Codec::default())
        .await
        .map(Response::into_inner)
}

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
            // Insecure credentials replace the TLS config: the https
            // endpoint has none left, so no connection is made and the
            // token, asked only once an attempt picked one, is never sent.
            let channel = endpoint(server.addr)
                .tls_config(ClientTlsConfig::new().ca_certificate(pki.ca()))
                .unwrap()
                .credentials(
                    ChannelCredentials::insecure().call_credentials(BearerToken::new("t").unwrap()),
                )
                .unwrap()
                .connect_lazy();
            let err = whoami(channel).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            assert!(err.message().contains("needs a TLS config"), "{err:?}");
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

async fn call(channel: Channel, path: &str) -> Code {
    match Client::new(channel)
        .unary(Request::new(Empty {}), path, Codec::default())
        .await
    {
        Ok(_) => Code::Ok,
        Err(status) => status.code(),
    }
}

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

// --- Certificate reloading --------------------------------------------------

/// Calls in a loop on `channel` until `stop`, counting what succeeds and
/// failing on the first error.
fn load(channel: Channel, stop: Rc<Cell<bool>>, done: Rc<Cell<u32>>) -> rt::JoinHandle<()> {
    rt::spawn(async move {
        while !stop.get() {
            let reply = whoami(channel.clone()).await;
            if let Err(err) = reply {
                panic!("a call on an open connection failed: {err:?}");
            }
            done.set(done.get() + 1);
            rt::sleep(Duration::from_millis(1)).await;
        }
    })
}

/// The server's identity is replaced while calls run: connections already
/// open keep working, and new handshakes present the new certificate.
#[test]
fn a_rotated_server_certificate_is_used_by_new_connections_only() {
    let old = Pki::new();
    let new = Pki::new();
    rt::test(|| {
        let (old, new) = (old.clone(), new.clone());
        async move {
            let store = Arc::new(
                CertificateStore::new(KeyMaterial::new().with_identity(old.server.identity()))
                    .unwrap(),
            );
            let tls = ServerTlsConfig::new().certificate_provider(store.clone());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let trusts_old = || ClientTlsConfig::new().ca_certificate(old.ca());
            let trusts_new = || ClientTlsConfig::new().ca_certificate(new.ca());

            // Load on connections made before the rotation.
            let stop = Rc::new(Cell::new(false));
            let done = Rc::new(Cell::new(0));
            let mut loaders = Vec::new();
            for _ in 0..4 {
                let channel = tls_channel(server.addr, trusts_old());
                whoami(channel.clone()).await.unwrap();
                loaders.push(load(channel, stop.clone(), done.clone()));
            }
            assert!(
                whoami(tls_channel(server.addr, trusts_new()))
                    .await
                    .is_err()
            );
            rt::sleep(Duration::from_millis(20)).await;

            store
                .update(KeyMaterial::new().with_identity(new.server.identity()))
                .unwrap();
            let before = done.get();
            rt::sleep(Duration::from_millis(20)).await;
            // New connections get the new certificate.
            whoami(tls_channel(server.addr, trusts_new()))
                .await
                .unwrap();
            let err = whoami(tls_channel(server.addr, trusts_old()))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            rt::sleep(Duration::from_millis(20)).await;
            stop.set(true);
            for loader in loaders {
                loader.await.unwrap();
            }
            // The old connections kept serving through the rotation.
            assert!(done.get() > before, "{} then {}", before, done.get());
            server.shutdown().await;
        }
    });
}

/// The client CA of a mutual-TLS server is replaced: new handshakes verify
/// clients against the new CA.
#[test]
fn a_rotated_client_ca_applies_to_new_handshakes() {
    let old = Pki::new();
    let new = Pki::new();
    rt::test(|| {
        let (old, new) = (old.clone(), new.clone());
        async move {
            let store = Arc::new(
                CertificateStore::new(
                    KeyMaterial::new()
                        .with_identity(old.server.identity())
                        .with_roots(old.ca()),
                )
                .unwrap(),
            );
            let tls = ServerTlsConfig::new().certificate_provider(store.clone());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let client = |pki: &Pki| {
                ClientTlsConfig::new()
                    .ca_certificate(old.ca())
                    .identity(pki.admin.identity())
            };
            let open = tls_channel(server.addr, client(&old));
            assert_eq!(
                whoami(open.clone()).await.unwrap().peer_cert,
                old.admin.der()
            );
            assert!(
                whoami(tls_channel(server.addr, client(&new)))
                    .await
                    .is_err()
            );

            store
                .update(
                    KeyMaterial::new()
                        .with_identity(old.server.identity())
                        .with_roots(new.ca()),
                )
                .unwrap();
            assert_eq!(
                whoami(tls_channel(server.addr, client(&new)))
                    .await
                    .unwrap()
                    .peer_cert,
                new.admin.der()
            );
            assert!(
                whoami(tls_channel(server.addr, client(&old)))
                    .await
                    .is_err()
            );
            // The connection made before still works.
            assert_eq!(whoami(open).await.unwrap().peer_cert, old.admin.der());
            server.shutdown().await;
        }
    });
}

/// A client's certificate and trusted CAs are replaced: its next
/// connections present the new certificate.
#[test]
fn a_rotated_client_identity_is_presented_by_new_connections() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let tls = ServerTlsConfig::new()
                .identity(pki.server.identity())
                .client_ca_root(pki.ca());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let store = Arc::new(
                CertificateStore::new(
                    KeyMaterial::new()
                        .with_identity(pki.user.identity())
                        .with_roots(pki.ca()),
                )
                .unwrap(),
            );
            let endpoint = endpoint(server.addr)
                .tls_config(ClientTlsConfig::new().certificate_provider(store.clone()))
                .unwrap();
            let before = endpoint.connect_lazy();
            assert_eq!(
                whoami(before.clone()).await.unwrap().peer_cert,
                pki.user.der()
            );
            store
                .update(
                    KeyMaterial::new()
                        .with_identity(pki.admin.identity())
                        .with_roots(pki.ca()),
                )
                .unwrap();
            assert_eq!(
                whoami(endpoint.connect_lazy()).await.unwrap().peer_cert,
                pki.admin.der()
            );
            assert_eq!(whoami(before).await.unwrap().peer_cert, pki.user.der());
            server.shutdown().await;
        }
    });
}

/// A file per test, rewritten at the start of each run.
fn file(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "grpc-compio-tls-security-{}-{name}",
        std::process::id()
    ))
}

/// Certificates rotated on disk are picked up after the refresh interval,
/// while calls keep running.
#[test]
fn a_pem_file_watcher_picks_up_rotated_files() {
    let old = Pki::new();
    let new = Pki::new();
    rt::test(|| {
        let (old, new) = (old.clone(), new.clone());
        async move {
            let (cert, key) = (file("watch-cert.pem"), file("watch-key.pem"));
            crate::common::real_fs::write(&cert, &old.server.cert).unwrap();
            crate::common::real_fs::write(&key, &old.server.key).unwrap();
            let watcher = PemFileWatcher::builder()
                .identity(&cert, &key)
                .refresh_interval(Duration::from_secs(1))
                .build()
                .unwrap();
            let tls = ServerTlsConfig::new().certificate_provider(Arc::new(watcher));
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let trusts = |pki: &Pki| ClientTlsConfig::new().ca_certificate(pki.ca());

            let stop = Rc::new(Cell::new(false));
            let done = Rc::new(Cell::new(0));
            let channel = tls_channel(server.addr, trusts(&old));
            whoami(channel.clone()).await.unwrap();
            let loader = load(channel, stop.clone(), done.clone());

            // A rotation: the key first, then the certificate. Within the
            // interval nothing changes.
            crate::common::real_fs::write(&key, &new.server.key).unwrap();
            crate::common::real_fs::write(&cert, &new.server.cert).unwrap();
            whoami(tls_channel(server.addr, trusts(&old)))
                .await
                .unwrap();
            rt::sleep(Duration::from_millis(1100)).await;
            whoami(tls_channel(server.addr, trusts(&new)))
                .await
                .unwrap();
            assert!(
                whoami(tls_channel(server.addr, trusts(&old)))
                    .await
                    .is_err()
            );

            stop.set(true);
            loader.await.unwrap();
            assert!(done.get() > 0);
            server.shutdown().await;
            let _ = crate::common::real_fs::remove_file(&cert);
            let _ = crate::common::real_fs::remove_file(&key);
        }
    });
}

/// `Authenticated(None)` takes any TLS peer, with or without a
/// certificate, and no plaintext one.
#[test]
fn any_tls_peer_is_authenticated() {
    use grpc_compio::authz::{Permission, Principal, Rule};
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let policy = AuthorizationPolicy::new("tls-only").allow_rule(
                Rule::new("tls")
                    .principal(Principal::Authenticated(None))
                    .permission(Permission::Any),
            );
            let tls = ServerTlsConfig::new().identity(pki.server.identity());
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(tls)
                    .unwrap()
                    .authorization_policy(policy.clone()),
            )
            .await;
            let channel = tls_channel(server.addr, ClientTlsConfig::new().ca_certificate(pki.ca()));
            assert_eq!(call(channel, "/test.Whoami/Get").await, Code::Ok);
            server.shutdown().await;

            let plain = start(Whoami, Server::builder().authorization_policy(policy)).await;
            let channel = Endpoint::from_shared(format!("http://{}", plain.addr))
                .unwrap()
                .connect_lazy();
            assert_eq!(
                call(channel, "/test.Whoami/Get").await,
                Code::PermissionDenied
            );
            plain.shutdown().await;
        }
    });
}

// --- Per-endpoint transport security (xDS, gRFC A29) -------------------------

/// A server whose certificate has only a SPIFFE ID: no host name check
/// could pass it, SAN matchers can.
#[test]
fn san_matchers_replace_the_host_name_check() {
    use grpc_compio::authz::StringMatch;
    use grpc_compio::transport::SanMatchers;
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            // The admin certificate: a URI SAN and nothing else.
            let tls = ServerTlsConfig::new().identity(pki.admin.identity());
            let server = start(Whoami, Server::builder().tls_config(tls).unwrap()).await;
            let trusting = |ca: Certificate| ClientTlsConfig::new().ca_certificate(ca);

            // The usual check: 127.0.0.1 isn't in the certificate.
            assert!(
                whoami(tls_channel(server.addr, trusting(pki.ca())))
                    .await
                    .is_err()
            );
            let matching = SanMatchers::new([
                StringMatch::exact("spiffe://elsewhere"),
                StringMatch::prefix("spiffe://test.example/"),
            ]);
            let config = trusting(pki.ca()).server_name_check(matching.clone());
            whoami(tls_channel(server.addr, config)).await.unwrap();
            let wrong = SanMatchers::new([StringMatch::exact("spiffe://test.example/user")]);
            let config = trusting(pki.ca()).server_name_check(wrong);
            let err = whoami(tls_channel(server.addr, config)).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            // No matchers: any certificate the CA signed.
            let config = trusting(pki.ca()).server_name_check(SanMatchers::default());
            whoami(tls_channel(server.addr, config)).await.unwrap();
            // The chain is still checked.
            let config = trusting(other.ca()).server_name_check(matching);
            assert!(whoami(tls_channel(server.addr, config)).await.is_err());
            // Any check: a closure.
            let config = trusting(pki.ca()).server_name_check(
                |names: &grpc_compio::transport::SubjectAltNames| {
                    names.uris().iter().any(|u| u.ends_with("/admin"))
                },
            );
            whoami(tls_channel(server.addr, config)).await.unwrap();
            server.shutdown().await;
        }
    });
}

/// One transport security, built once from a certificate provider, dials
/// several endpoints; a rotation reaches every endpoint's new connections.
#[test]
fn transport_security_is_shared_by_endpoints() {
    use grpc_compio::authz::StringMatch;
    use grpc_compio::transport::{SanMatchers, TransportSecurity};
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let mtls = || {
                ServerTlsConfig::new()
                    .identity(pki.server.identity())
                    .client_ca_root(pki.ca())
            };
            let a = start(Whoami, Server::builder().tls_config(mtls()).unwrap()).await;
            let b = start(Whoami, Server::builder().tls_config(mtls()).unwrap()).await;
            let store = Arc::new(
                CertificateStore::new(
                    KeyMaterial::new()
                        .with_roots(pki.ca())
                        .with_identity(pki.user.identity()),
                )
                .unwrap(),
            );
            let security = TransportSecurity::new(
                ClientTlsConfig::new()
                    .certificate_provider(store.clone())
                    .server_name_check(SanMatchers::new([StringMatch::exact("localhost")])),
            )
            .unwrap();
            fn send<T: Send + Sync>(_: &T) {}
            send(&security);
            let channel = |addr: SocketAddr| {
                endpoint(addr)
                    .transport_security(&security)
                    .unwrap()
                    .connect_lazy()
            };
            for server in [&a, &b] {
                let reply = whoami(channel(server.addr)).await.unwrap();
                assert_eq!(reply.peer_cert, pki.user.der());
            }
            store
                .update(
                    KeyMaterial::new()
                        .with_roots(pki.ca())
                        .with_identity(pki.admin.identity()),
                )
                .unwrap();
            for server in [&a, &b] {
                let reply = whoami(channel(server.addr)).await.unwrap();
                assert_eq!(reply.peer_cert, pki.admin.der());
            }
            a.shutdown().await;
            b.shutdown().await;
        }
    });
}

// --- rustls configs built elsewhere -----------------------------------------

use grpc_compio::transport::rustls as rtls;

/// rustls's ring provider, as grpc-compio uses (deprecated in rustls 0.23.48).
#[allow(deprecated)]
fn ring() -> Arc<rtls::crypto::CryptoProvider> {
    Arc::new(rtls::crypto::ring::default_provider())
}

fn roots(pki: &Pki) -> rtls::RootCertStore {
    let mut roots = rtls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(pki.ca.as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    roots
}

fn chain(pem: &Pem) -> Vec<CertificateDer<'static>> {
    CertificateDer::pem_slice_iter(pem.cert.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap()
}

fn private_key(pem: &Pem) -> rustls::pki_types::PrivateKeyDer<'static> {
    rustls::pki_types::PrivateKeyDer::from_pem_slice(pem.key.as_bytes()).unwrap()
}

/// A server certificate resolver that loads its key pair on every handshake,
/// as one that follows files on disk does, and counts the handshakes.
struct Rereading {
    pem: Pem,
    handshakes: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for Rereading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rereading")
            .field("handshakes", &self.handshakes)
            .finish_non_exhaustive()
    }
}

impl rtls::server::ResolvesServerCert for Rereading {
    fn resolve(
        &self,
        _hello: rtls::server::ClientHello<'_>,
    ) -> Option<Arc<rtls::sign::CertifiedKey>> {
        self.handshakes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key = ring()
            .key_provider
            .load_private_key(private_key(&self.pem))
            .ok()?;
        Some(Arc::new(rtls::sign::CertifiedKey::new(
            chain(&self.pem),
            key,
        )))
    }
}

/// A TLS 1.3 only server config with mutual TLS, a resolver that rereads its
/// key pair, and an ALPN list of its own.
fn custom_server(pki: &Pki, resolver: Arc<Rereading>) -> Arc<rtls::ServerConfig> {
    let verifier =
        rtls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots(pki)), ring())
            .build()
            .unwrap();
    let mut config = rtls::ServerConfig::builder_with_provider(ring())
        .with_protocol_versions(&[&rtls::version::TLS13])
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(resolver);
    config.alpn_protocols = vec![b"x-other".to_vec()];
    Arc::new(config)
}

fn custom_client(
    pki: &Pki,
    versions: &[&'static rtls::SupportedProtocolVersion],
) -> Arc<rtls::ClientConfig> {
    let mut config = rtls::ClientConfig::builder_with_provider(ring())
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots(pki))
        .with_client_auth_cert(chain(&pki.admin), private_key(&pki.admin))
        .unwrap();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(config)
}

#[test]
fn rustls_configs_from_elsewhere_with_a_cert_resolver_and_mtls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let resolver = Arc::new(Rereading {
                pem: pki.server.clone(),
                handshakes: Default::default(),
            });
            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::from_rustls(custom_server(
                        &pki,
                        resolver.clone(),
                    )))
                    .unwrap(),
            )
            .await;
            let both = [&rtls::version::TLS12, &rtls::version::TLS13];
            let tls = || ClientTlsConfig::from_rustls(custom_client(&pki, &both));

            // Mutual TLS: each side sees the other's certificate, and the
            // channel is private enough for a bearer token.
            let credentials =
                ChannelCredentials::tls(tls()).call_credentials(BearerToken::new("t0ken").unwrap());
            let channel = endpoint(server.addr)
                .credentials(credentials)
                .unwrap()
                .connect_lazy();
            let response = Client::new(channel)
                .unary(Request::new(Empty {}), "/test.Whoami/Get", Codec::default())
                .await
                .unwrap();
            let server_leaf = response.peer_certs().unwrap()[0].to_vec();
            assert_eq!(server_leaf, pki.server.der());
            let reply = response.into_inner();
            assert_eq!(reply.auth, "tls/privacy");
            assert_eq!(reply.peer_cert, pki.admin.der());
            assert_eq!(reply.authorization, ["Bearer t0ken"]);

            // Each connection's handshake asks the resolver again.
            let again = whoami(tls_channel(server.addr, tls())).await.unwrap();
            assert_eq!(again.peer_cert, pki.admin.der());
            assert_eq!(
                resolver
                    .handshakes
                    .load(std::sync::atomic::Ordering::Relaxed),
                2
            );

            // The server's version range is its own: a TLS 1.2 client fails.
            let old = ClientTlsConfig::from_rustls(custom_client(&pki, &[&rtls::version::TLS12]));
            let refused = whoami(tls_channel(server.addr, old)).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
            server.shutdown().await;
        }
    });
}

#[test]
fn rustls_configs_replace_the_other_tls_settings() {
    let pki = Pki::new();
    let resolver = Arc::new(Rereading {
        pem: pki.server.clone(),
        handshakes: Default::default(),
    });
    let server = ServerTlsConfig::from_rustls(custom_server(&pki, resolver));
    assert!(
        Server::builder()
            .tls_config(server.clone().identity(pki.server.identity()))
            .is_err()
    );
    assert!(
        Server::builder()
            .tls_config(server.client_ca_root(pki.ca()))
            .is_err()
    );
    let client = ClientTlsConfig::from_rustls(custom_client(&pki, &[&rtls::version::TLS13]));
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    assert!(
        endpoint(addr)
            .tls_config(client.clone().ca_certificate(pki.ca()))
            .is_err()
    );
    assert!(
        endpoint(addr)
            .tls_config(client.identity(pki.user.identity()))
            .is_err()
    );
}

/// A connection gate picks TLS per connection: its own over a plaintext
/// server, or plaintext over a TLS server.
#[test]
fn the_connection_gate_picks_tls_per_connection() {
    use grpc_compio::server::{Admission, IncomingConnection};
    use grpc_compio::transport::ServerTransportSecurity;
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let security = ServerTransportSecurity::new(
                ServerTlsConfig::new().identity(pki.server.identity()),
            )
            .unwrap();
            let server = start(
                Whoami,
                Server::builder().connection_gate(move |_: &IncomingConnection| {
                    Admission::serve().tls(&security)
                }),
            )
            .await;
            let tls = ClientTlsConfig::new().ca_certificate(pki.ca());
            assert_eq!(
                whoami(tls_channel(server.addr, tls)).await.unwrap().auth,
                "tls/privacy"
            );
            server.shutdown().await;

            let server = start(
                Whoami,
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(pki.server.identity()))
                    .unwrap()
                    .connection_gate(|_: &IncomingConnection| Admission::serve().plaintext()),
            )
            .await;
            let plain = Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .connect_lazy();
            assert_eq!(whoami(plain).await.unwrap().auth, "insecure/none");
            server.shutdown().await;
        }
    });
}

/// Hands out one update, then nothing more.
struct OneUpdate(Option<grpc_compio::client::resolver::ResolverUpdate>);

impl grpc_compio::client::resolver::NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<grpc_compio::client::resolver::ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// A resolved endpoint that carries a `TransportSecurity` attribute is
/// dialed with it: per-endpoint TLS, as xDS sets it per cluster.
#[test]
fn an_endpoint_attribute_secures_its_subchannel() {
    use grpc_compio::client::lb::Policy;
    use grpc_compio::client::resolver::{ResolvedEndpoint, ResolverUpdate};
    use grpc_compio::transport::TransportSecurity;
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
            let security =
                TransportSecurity::new(ClientTlsConfig::new().ca_certificate(pki.ca())).unwrap();
            let balanced = |endpoint: ResolvedEndpoint| {
                Channel::balance_with(
                    Endpoint::from_static("http://localhost"),
                    OneUpdate(Some(ResolverUpdate::new([endpoint]))),
                    Policy::RoundRobin,
                )
            };
            let secured =
                balanced(ResolvedEndpoint::new([server.addr]).with_attribute(security.clone()));
            assert_eq!(whoami(secured).await.unwrap().auth, "tls/privacy");
            // Without the attribute, the template's plaintext fails.
            let plain = balanced(ResolvedEndpoint::new([server.addr]));
            assert!(whoami(plain).await.is_err());
            server.shutdown().await;
        }
    });
}

/// Native roots: the OS trust store, loaded once; with a CA of our own
/// as well, the config builds even where the OS has none.
#[test]
fn native_roots_add_the_os_trust_store() {
    let pki = Pki::new();
    let native = Endpoint::from_static("https://example.com")
        .tls_config(ClientTlsConfig::new().with_native_roots());
    if let Err(err) = &native {
        assert!(err.to_string().contains("trust store"), "{err}");
    }
    // Loaded once: a second build sees the same answer.
    let again = Endpoint::from_static("https://example.com")
        .tls_config(ClientTlsConfig::new().with_native_roots());
    assert_eq!(native.is_ok(), again.is_ok());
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
            // Our CA plus the OS's: our server is still trusted.
            let tls = ClientTlsConfig::new()
                .with_native_roots()
                .ca_certificate(pki.ca());
            assert_eq!(
                whoami(tls_channel(server.addr, tls)).await.unwrap().auth,
                "tls/privacy"
            );
            server.shutdown().await;
        }
    });
}
