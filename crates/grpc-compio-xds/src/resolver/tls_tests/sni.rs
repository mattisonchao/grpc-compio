//! gRFC A101: SNI and SAN validation against it.

use super::*;

/// The SNI of each handshake a backend saw.
type SeenSni = std::sync::Arc<std::sync::Mutex<Vec<Option<String>>>>;

#[derive(Debug)]
struct RecordSni {
    key: std::sync::Arc<grpc_compio::transport::rustls::sign::CertifiedKey>,
    seen: SeenSni,
}

impl grpc_compio::transport::rustls::server::ResolvesServerCert for RecordSni {
    fn resolve(
        &self,
        hello: grpc_compio::transport::rustls::server::ClientHello<'_>,
    ) -> Option<std::sync::Arc<grpc_compio::transport::rustls::sign::CertifiedKey>> {
        self.seen
            .lock()
            .unwrap()
            .push(hello.server_name().map(str::to_owned));
        Some(self.key.clone())
    }
}

/// A backend presenting `pki`'s certificate that records the SNI it gets.
async fn recording_backend(pki: &Pki) -> (SocketAddr, rt::JoinHandle<()>, SeenSni) {
    use grpc_compio::transport::rustls;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    #[allow(deprecated)]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let chain = vec![CertificateDer::from_pem_slice(pki.cert.as_bytes()).unwrap()];
    let key = provider
        .key_provider
        .load_private_key(PrivateKeyDer::from_pem_slice(pki.key.as_bytes()).unwrap())
        .unwrap();
    let seen = SeenSni::default();
    let resolver = std::sync::Arc::new(RecordSni {
        key: std::sync::Arc::new(rustls::sign::CertifiedKey::new(chain, key)),
        seen: seen.clone(),
    });
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(resolver);
    let listener = grpc_compio::server::Listener::bind(
        "127.0.0.1:0".parse().unwrap(),
        grpc_compio::server::ListenerOptions::new(),
    )
    .await
    .unwrap();
    let addr = listener.local_addr().unwrap();
    let mut server = grpc_compio::server::Server::builder()
        .tls_config(ServerTlsConfig::from_rustls(std::sync::Arc::new(config)))
        .unwrap();
    let router = server.add_service(Echo);
    let task = rt::spawn(async move {
        let _ = router
            .serve_with_listener(listener, std::future::pending())
            .await;
    });
    (addr, task, seen)
}

/// Endpoints of cluster `name`: `backend`, with EDS hostname `hostname`.
fn endpoints_with_hostname(name: &str, backend: SocketAddr, hostname: &str) -> prost_types::Any {
    use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
    let mut ep = lb_endpoint(&backend.ip().to_string(), u32::from(backend.port()));
    if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) = &mut ep.host_identifier {
        e.hostname = hostname.into();
    }
    any(
        "envoy.config.endpoint.v3.ClusterLoadAssignment",
        &cla(name, vec![locality("z", 0, 1, vec![ep])]),
    )
}

/// One call through the cluster TLS `edit` makes (SAN matcher
/// `san`), to a backend with DNS SANs `dns` and EDS hostname `hostname`:
/// the call's result and the SNI the backend saw.
fn sni_call(
    test: &str,
    dns: &[&str],
    hostname: &str,
    san: &str,
    edit: fn(&mut tls_pb::UpstreamTlsContext),
) -> (Result<i64, Code>, Vec<Option<String>>) {
    let pki = pki_with(test, dns);
    let hostname = hostname.to_owned();
    let san = san.to_owned();
    let out = std::sync::Arc::new(std::sync::Mutex::new(None));
    rt::test(|| {
        let pki = pki.clone();
        let out = out.clone();
        let (hostname, san) = (hostname.clone(), san.clone());
        async move {
            let (addr, _backend, seen) = recording_backend(&pki).await;
            let store = store_for(addr, tls_cluster_with("c1", Some("roots"), &san, edit));
            store.set(
                ResourceType::ClusterLoadAssignment,
                "c1",
                endpoints_with_hostname("c1", addr, &hostname),
            );
            let fake = Fake::serving(store).await;
            let update = resolve(&fake, &pki, true).await;
            let result = echo(channel_over(update)).await;
            fake.shutdown().await;
            let seen = seen.lock().unwrap().clone();
            *out.lock().unwrap() = Some((result.map_err(|s| s.code()), seen));
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
    out.lock().unwrap().take().unwrap()
}

#[test]
fn the_clusters_sni_is_sent_and_checked() {
    // auto_sni_san_validation replaces the SAN matchers (which would
    // refuse): the certificate's DNS SAN matches the SNI, ignoring case.
    let (result, seen) = sni_call("sni", &["Backend.Example"], "", "spiffe://td/other", |u| {
        u.sni = "backend.example".into();
        u.auto_sni_san_validation = true;
    });
    assert_eq!(result.unwrap(), 5);
    assert!(
        seen.iter().all(|s| s.as_deref() == Some("backend.example")),
        "{seen:?}"
    );
    // A wildcard SAN stands for one label.
    let (result, _) = sni_call(
        "sni-wild",
        &["*.wild.example"],
        "",
        "spiffe://td/other",
        |u| {
            u.sni = "a.wild.example".into();
            u.auto_sni_san_validation = true;
        },
    );
    assert_eq!(result.unwrap(), 5);
    // Not matching: refused.
    let (result, seen) = sni_call(
        "sni-no",
        &["backend.example"],
        "",
        "spiffe://td/backend",
        |u| {
            u.sni = "other.example".into();
            u.auto_sni_san_validation = true;
        },
    );
    assert_eq!(result.unwrap_err(), Code::Unavailable);
    assert_eq!(seen.first(), Some(&Some("other.example".to_owned())));
    // Without auto_sni_san_validation, the SNI is sent and the matchers
    // decide.
    let (result, seen) = sni_call("sni-matchers", &[], "", "spiffe://td/backend", |u| {
        u.sni = "other.example".into();
    });
    assert_eq!(result.unwrap(), 5);
    assert_eq!(seen.first(), Some(&Some("other.example".to_owned())));
}

#[test]
fn auto_host_sni_sends_the_endpoints_hostname_without_its_port() {
    let (result, seen) = sni_call(
        "auto-host",
        &["host.example"],
        "host.example:8443",
        "spiffe://td/other",
        |u| {
            u.sni = "fallback.example".into();
            u.auto_host_sni = true;
            u.auto_sni_san_validation = true;
        },
    );
    assert_eq!(result.unwrap(), 5);
    assert_eq!(seen.first(), Some(&Some("host.example".to_owned())));
    // No hostname: the cluster's SNI.
    let (_, seen) = sni_call("auto-host-none", &[], "", "spiffe://td/backend", |u| {
        u.sni = "fallback.example".into();
        u.auto_host_sni = true;
    });
    assert_eq!(seen.first(), Some(&Some("fallback.example".to_owned())));
}

#[test]
fn without_an_sni_none_is_sent_and_the_matchers_decide() {
    // auto_sni_san_validation without an SNI falls back to the SAN
    // matchers, as gRFC A101 says (gRPC C++ master refuses every
    // certificate here).
    let (result, seen) = sni_call("no-sni", &[], "", "spiffe://td/backend", |u| {
        u.auto_sni_san_validation = true;
    });
    assert_eq!(result.unwrap(), 5);
    // Not even the channel's host.
    assert!(seen.iter().all(Option::is_none), "{seen:?}");
}

/// GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE sends the channel's host
/// when no SNI applies, as before gRFC A101.
#[test]
fn the_revert_switch_sends_the_channels_host() {
    use crate::resource::cluster::{CertificateProviderInstance, RootCerts};
    let pki = pki("revert");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (addr, _backend, seen) = recording_backend(&pki).await;
            let fake = Fake::start().await;
            let bootstrap = client(&fake, &pki.ca_file).bootstrap().clone();
            let providers = crate::certs::Providers::new(bootstrap);
            let upstream = crate::resource::cluster::UpstreamTls {
                roots: RootCerts::Provider(CertificateProviderInstance {
                    instance_name: "roots".into(),
                    certificate_name: String::new(),
                }),
                identity: None,
                san_matchers: vec![],
                sni: String::new(),
                auto_host_sni: false,
                auto_sni_san_validation: false,
            };
            for authority in [true, false] {
                let tls = providers.client_tls(&upstream, None, authority).unwrap();
                let endpoint = grpc_compio::client::resolver::ResolvedEndpoint::new([addr])
                    .with_attribute(tls);
                let update = ResolverUpdate::new([endpoint]);
                assert_eq!(echo(channel_over(update)).await.unwrap(), 5);
            }
            assert_eq!(seen.lock().unwrap().first(), Some(&Some("svc".to_owned())));
            assert_eq!(seen.lock().unwrap().last(), Some(&None));
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}

/// A leaf cluster reached both directly and through an aggregate cluster
/// builds its TLS once per config: both trees' endpoints get it.
#[test]
fn a_cluster_tls_is_built_once_per_config() {
    let pki = pki("once");
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let store = store_for(
                "127.0.0.1:1".parse().unwrap(),
                tls_cluster("c1", Some("roots"), "spiffe://td/backend"),
            );
            store.set(
                ResourceType::RouteConfiguration,
                "rc",
                route_config("rc", &[("/agg/", "agg"), ("/", "c1")]),
            );
            store.set(
                ResourceType::Cluster,
                "agg",
                aggregate_cluster("agg", &["c1"]),
            );
            let fake = Fake::serving(store).await;
            let update = resolve(&fake, &pki, true).await;
            assert_eq!(update.endpoints.len(), 2, "{:?}", update.endpoints);
            assert!(
                update
                    .endpoints
                    .iter()
                    .all(|e| e.attributes.get::<TransportSecurity>().is_some())
            );
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_file(&pki.ca_file));
}
