//! Client-side xDS credentials (gRFC A29), end to end: a cluster's
//! UpstreamTlsContext from the fake management server becomes the TLS its
//! endpoints are dialed with, roots from a bootstrap certificate provider
//! and the backend checked by SAN matchers. Runs on compio and on
//! compio-sim.

use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::{NameResolver, ResolverUpdate};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{Identity, ServerTlsConfig};
use grpc_compio::{Code, Request, Response, Status, rt};

use super::*;
use crate::bootstrap::Bootstrap;
use crate::client::XdsClient;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use crate::resource::ResourceType;
use crate::resource::cluster::tests::eds_cluster;
use crate::resource::testutil::any;
use crate::testing::*;

mod sni;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Num, Num>::default())
            .unary(call, |req: Request<Num>| async move {
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

/// A CA (its PEM written to a file) and a backend certificate with only a
/// SPIFFE ID.
#[derive(Clone)]
struct Pki {
    ca_file: std::path::PathBuf,
    cert: String,
    key: String,
}

fn pki(test: &str) -> Pki {
    pki_with(test, &[])
}

/// As [`pki`], the backend certificate also naming `dns`.
fn pki_with(test: &str, dns: &[&str]) -> Pki {
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, SanType,
    };
    let key = || KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "a29 test CA");
    let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
    let mut leaf = CertificateParams::new(Vec::<String>::new()).unwrap();
    leaf.subject_alt_names
        .push(SanType::URI("spiffe://td/backend".try_into().unwrap()));
    for name in dns {
        leaf.subject_alt_names
            .push(SanType::DnsName((*name).try_into().unwrap()));
    }
    let leaf_key = key();
    let cert = leaf.signed_by(&leaf_key, &ca).unwrap();
    let ca_file = std::env::temp_dir().join(format!(
        "grpc-compio-xds-a29-{}-{test}.pem",
        std::process::id()
    ));
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(&ca_file, ca.pem())).unwrap();
    Pki {
        ca_file,
        cert: cert.pem(),
        key: leaf_key.serialize_pem(),
    }
}

/// A cluster `name` whose endpoints take TLS with roots from provider
/// `roots`, and the backend's SAN matched by `san`.
fn tls_cluster(name: &str, roots: Option<&str>, san: &str) -> prost_types::Any {
    tls_cluster_with(name, roots, san, |_| {})
}

/// As [`tls_cluster`], with the UpstreamTlsContext changed by `edit`.
fn tls_cluster_with(
    name: &str,
    roots: Option<&str>,
    san: &str,
    edit: impl FnOnce(&mut tls_pb::UpstreamTlsContext),
) -> prost_types::Any {
    let mut c = eds_cluster(name, "");
    let validation = match roots {
        Some(roots) => tls_pb::CertificateValidationContext {
            ca_certificate_provider_instance: Some(tls_pb::CertificateProviderPluginInstance {
                instance_name: roots.into(),
                certificate_name: String::new(),
            }),
            #[allow(deprecated)]
            match_subject_alt_names: vec![matcher_pb::StringMatcher {
                match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(san.into())),
                ignore_case: false,
            }],
            ..Default::default()
        },
        None => tls_pb::CertificateValidationContext {
            system_root_certs: Some(Default::default()),
            ..Default::default()
        },
    };
    let mut upstream = tls_pb::UpstreamTlsContext {
        common_tls_context: Some(tls_pb::CommonTlsContext {
            validation_context_type: Some(
                tls_pb::common_tls_context::ValidationContextType::ValidationContext(validation),
            ),
            ..Default::default()
        }),
        ..Default::default()
    };
    edit(&mut upstream);
    c.transport_socket = Some(core_pb::TransportSocket {
        name: "envoy.transport_sockets.tls".into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
            "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext",
            &upstream,
        ))),
    });
    any("envoy.config.cluster.v3.Cluster", &c)
}

fn client(fake: &Fake, ca_file: &std::path::Path) -> XdsClient {
    let bootstrap = Bootstrap::from_json(&format!(
        r#"{{
            "xds_servers": [{{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}]}}],
            "node": {{"id": "client-node"}},
            "certificate_providers": {{
                "roots": {{"plugin_name": "file_watcher", "config": {{"ca_certificate_file": "{}"}}}}
            }}
        }}"#,
        fake.addr(),
        ca_file.display()
    ))
    .unwrap();
    XdsClient::builder(bootstrap)
        .does_not_exist_timeout(DNE)
        .build()
}

/// Hands out one update, then nothing more.
struct OneUpdate(Option<ResolverUpdate>);

impl grpc_compio::client::resolver::NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// A channel over the endpoints of `update`, round robin.
fn channel_over(update: ResolverUpdate) -> Channel {
    Channel::balance_with(
        Endpoint::from_static("http://svc"),
        OneUpdate(Some(ResolverUpdate::new(update.endpoints))),
        Policy::RoundRobin,
    )
}

async fn echo(channel: Channel) -> Result<i64, Status> {
    Client::new(channel)
        .unary(
            Request::new(Num { value: 5 }),
            "/test.Echo/Get",
            ProstCodec::<Num, Num>::default(),
        )
        .await
        .map(|r| r.into_inner().value)
}

async fn backend(pki: &Pki) -> (SocketAddr, rt::JoinHandle<()>) {
    let listener = grpc_compio::server::Listener::bind(
        "127.0.0.1:0".parse().unwrap(),
        grpc_compio::server::ListenerOptions::new(),
    )
    .await
    .unwrap();
    let addr = listener.local_addr().unwrap();
    let mut server = grpc_compio::server::Server::builder()
        .tls_config(ServerTlsConfig::new().identity(Identity::from_pem(&pki.cert, &pki.key)))
        .unwrap();
    let router = server.add_service(Echo);
    let task = rt::spawn(async move {
        let _ = router
            .serve_with_listener(listener, std::future::pending())
            .await;
    });
    (addr, task)
}

async fn resolve(fake: &Fake, pki: &Pki, xds_credentials: bool) -> ResolverUpdate {
    let client = client(fake, &pki.ca_file);
    let mut resolver = XdsResolver::new(&client, "xds:///svc")
        .unwrap()
        .xds_credentials(xds_credentials);
    rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap()
}

fn store_for(backend: SocketAddr, cluster: prost_types::Any) -> Rc<Store> {
    let store = Rc::new(Store::default());
    store.set(ResourceType::Listener, "svc", listener("svc", "rc"));
    store.set(
        ResourceType::RouteConfiguration,
        "rc",
        route_config("rc", &[("/", "c1")]),
    );
    store.set(ResourceType::Cluster, "c1", cluster);
    store.set(
        ResourceType::ClusterLoadAssignment,
        "c1",
        endpoints("c1", &[&backend.to_string()]),
    );
    store
}

#[test]
fn a_cluster_tls_secures_its_endpoints() {
    let pki = pki("secures");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (addr, _backend) = backend(&pki).await;
            let fake = Fake::serving(store_for(
                addr,
                tls_cluster("c1", Some("roots"), "spiffe://td/backend"),
            ))
            .await;
            let update = resolve(&fake, &pki, true).await;
            assert!(
                update
                    .endpoints
                    .iter()
                    .all(|e| e.attributes.get::<TransportSecurity>().is_some())
            );
            assert_eq!(echo(channel_over(update)).await.unwrap(), 5);
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}

#[test]
fn a_backend_whose_san_does_not_match_is_refused() {
    let pki = pki("san");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (addr, _backend) = backend(&pki).await;
            let fake = Fake::serving(store_for(
                addr,
                tls_cluster("c1", Some("roots"), "spiffe://td/other"),
            ))
            .await;
            let update = resolve(&fake, &pki, true).await;
            let err = echo(channel_over(update)).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{err:?}");
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}

#[test]
fn without_xds_credentials_endpoints_use_the_fallback() {
    let pki = pki("fallback");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (addr, _backend) = backend(&pki).await;
            let fake = Fake::serving(store_for(
                addr,
                tls_cluster("c1", Some("roots"), "spiffe://td/backend"),
            ))
            .await;
            let update = resolve(&fake, &pki, false).await;
            assert!(
                update
                    .endpoints
                    .iter()
                    .all(|e| e.attributes.get::<TransportSecurity>().is_none())
            );
            // The fallback is plaintext: the TLS backend refuses it.
            assert!(echo(channel_over(update)).await.is_err());
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}

#[test]
fn a_cluster_whose_tls_cannot_be_built_is_an_error() {
    let pki = pki("gone");
    // The provider's file is gone before the client first needs it.
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let fake = Fake::serving(store_for(
                addr,
                tls_cluster("c1", Some("roots"), "spiffe://td/backend"),
            ))
            .await;
            let update = resolve(&fake, &pki, true).await;
            assert!(update.endpoints.is_empty());
            let sc: serde_json::Value =
                serde_json::from_str(update.service_config.as_ref().unwrap()).unwrap();
            let error = &sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]["children"]
                ["cluster:c1"]["childPolicy"][0]["cds_experimental"]["error"];
            assert!(
                error.as_str().unwrap().contains("cluster \"c1\""),
                "{error}"
            );
            fake.shutdown().await;
        }
    });
}

/// System root certificates are gRPC's default roots (here the OS trust
/// store): the endpoints get TLS that trusts them, and so not the test CA.
#[test]
fn system_root_certificates_are_the_os_trust_store() {
    let pki = pki("system");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (addr, _backend) = backend(&pki).await;
            let fake = Fake::serving(store_for(addr, tls_cluster("c1", None, ""))).await;
            let update = resolve(&fake, &pki, true).await;
            let sc: serde_json::Value =
                serde_json::from_str(update.service_config.as_ref().unwrap()).unwrap();
            let error = sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]
                ["children"]["cluster:c1"]["childPolicy"][0]["cds_experimental"]["error"]
                .as_str()
                .map(str::to_owned);
            match error {
                // A machine without a trust store can't build it, and says so.
                Some(error) => assert!(error.contains("trust store"), "{error}"),
                None => {
                    assert!(
                        update
                            .endpoints
                            .iter()
                            .all(|e| e.attributes.get::<TransportSecurity>().is_some())
                    );
                    let err = echo(channel_over(update)).await.unwrap_err();
                    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
                }
            }
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}

/// With xDS credentials on, a cluster without TLS leaves its endpoints to
/// the channel's credentials.
#[test]
fn xds_credentials_leave_a_cluster_without_tls_alone() {
    let pki = pki("plain");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let fake = Fake::serving(store_for(addr, cluster("c1"))).await;
            let update = resolve(&fake, &pki, true).await;
            assert_eq!(update.endpoints.len(), 1);
            assert!(
                update.endpoints[0]
                    .attributes
                    .get::<TransportSecurity>()
                    .is_none()
            );
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}

/// A cluster's TLS stays across updates that leave it unchanged.
#[test]
fn a_cluster_tls_is_kept_across_updates() {
    let pki = pki("kept");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let store = store_for(
                "127.0.0.1:1".parse().unwrap(),
                tls_cluster("c1", Some("roots"), "spiffe://td/backend"),
            );
            let fake = Fake::serving(store.clone()).await;
            let client = client(&fake, &pki.ca_file);
            let mut resolver = XdsResolver::new(&client, "xds:///svc")
                .unwrap()
                .xds_credentials(true);
            let first = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
            assert!(
                first.endpoints[0]
                    .attributes
                    .get::<TransportSecurity>()
                    .is_some()
            );
            store.set(
                ResourceType::ClusterLoadAssignment,
                "c1",
                endpoints("c1", &["127.0.0.1:2"]),
            );
            let second = loop {
                let u = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
                if u.endpoints[0].addresses[0].to_string() == "127.0.0.1:2" {
                    break u;
                }
            };
            assert!(
                second.endpoints[0]
                    .attributes
                    .get::<TransportSecurity>()
                    .is_some()
            );
            drop((resolver, client));
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}
