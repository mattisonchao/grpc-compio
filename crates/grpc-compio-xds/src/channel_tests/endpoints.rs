//! Clusters that share a backend address, and EDS endpoints behind an HTTP CONNECT proxy.

#[allow(clippy::wildcard_imports)]
use super::*;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::lb::Policy;

/// Two clusters whose endpoints share a backend address both reach it: the
/// channel shares the connection, and each cluster's policy gets its own
/// endpoint (#135).
#[test]
fn clusters_sharing_a_backend_address_both_reach_it() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let scenario = Scenario::from_json(&format!(
            r#"{{
              "listeners": [{{"name": "svc", "route_config": "rc"}}],
              "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
                {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "b"}}], "cluster": "b"}},
                {{"prefix": "/", "cluster": "a"}}
              ]}}]}}],
              "clusters": [{{"name": "a"}}, {{"name": "b"}}],
              "endpoints": [{{"name": "a", "addresses": ["{0}"]}}, {{"name": "b", "addresses": ["{0}"]}}]
            }}"#,
            a.addr
        ))
        .unwrap();
        let fake = Fake::serving(Store::from_scenario(&scenario)).await;
        let client = fake.client();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://svc"),
            WithRegistry::new(
                XdsResolver::new(&client, "xds:///svc").unwrap(),
                lb::registry(Rc::new(LoadStore::default())),
            ),
            Policy::default(),
        );
        let health = HealthClient::new(channel);
        for _ in 0..3 {
            assert_eq!(who(&health, &[]).await, Ok("a"));
            assert_eq!(who(&health, &[("x-route", "b")]).await, Ok("a"));
        }

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
    });
}

/// A CONNECT proxy that tunnels to the target it is asked for, and the
/// targets it was asked for.
async fn connect_proxy() -> (
    SocketAddr,
    Rc<std::cell::RefCell<Vec<String>>>,
    rt::JoinHandle<()>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Rc::new(std::cell::RefCell::new(Vec::new()));
    let log = seen.clone();
    let accepting = rt::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let log = log.clone();
            rt::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match client.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                    }
                }
                let head = String::from_utf8(head).unwrap();
                let target = head
                    .lines()
                    .next()
                    .and_then(|l| l.strip_prefix("CONNECT "))
                    .and_then(|l| l.strip_suffix(" HTTP/1.1"))
                    .unwrap()
                    .to_owned();
                log.borrow_mut().push(target.clone());
                let Ok(mut server) = rt::TcpStream::connect(target.parse().unwrap()).await else {
                    return;
                };
                if client
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            })
            .detach();
        }
    });
    (addr, seen, accepting)
}

/// gRFC A86: a cluster whose transport socket is an
/// `Http11ProxyUpstreamTransport` reaches each endpoint with a proxy address
/// in its EDS metadata through that proxy, with `CONNECT` to the endpoint.
#[test]
fn an_eds_endpoint_is_reached_through_its_proxy() {
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::extensions::transport_sockets::http_11_proxy::v3 as http_11_pb;
    use crate::resource::ResourceType;
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality, sock};
    use crate::resource::testutil::any;
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let (proxy, seen, _accepting) = connect_proxy().await;
        let scenario = Scenario::from_json(
            r#"{
              "listeners": [{"name": "svc", "route_config": "rc"}],
              "route_configs": [{"name": "rc", "virtual_hosts": [{"domains": ["*"],
                "routes": [{"prefix": "/", "cluster": "a"}]}]}]
            }"#,
        )
        .unwrap();
        let store = Store::from_scenario(&scenario);
        let mut cluster = crate::resource::cluster::tests::eds_cluster("a", "");
        cluster.transport_socket = Some(core_pb::TransportSocket {
            name: "envoy.transport_sockets.http_11_proxy".into(),
            config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
                "envoy.extensions.transport_sockets.http_11_proxy.v3.Http11ProxyUpstreamTransport",
                &http_11_pb::Http11ProxyUpstreamTransport::default(),
            ))),
        });
        store.set(
            ResourceType::Cluster,
            "a",
            any("envoy.config.cluster.v3.Cluster", &cluster),
        );
        let mut endpoint = lb_endpoint(&a.addr.ip().to_string(), u32::from(a.addr.port()));
        endpoint.metadata = Some(core_pb::Metadata {
            typed_filter_metadata: [(
                "envoy.http11_proxy_transport_socket.proxy_address".to_owned(),
                any(
                    "envoy.config.core.v3.Address",
                    &sock(&proxy.ip().to_string(), u32::from(proxy.port())),
                ),
            )]
            .into(),
            ..Default::default()
        });
        store.set(
            ResourceType::ClusterLoadAssignment,
            "a",
            any(
                "envoy.config.endpoint.v3.ClusterLoadAssignment",
                &cla("a", vec![locality("z", 0, 1, vec![endpoint])]),
            ),
        );
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://svc").proxy(None),
            WithRegistry::new(
                XdsResolver::new(&client, "xds:///svc").unwrap(),
                lb::registry(Rc::new(LoadStore::default())),
            ),
            Policy::default(),
        );
        let health = HealthClient::new(channel);
        for _ in 0..3 {
            assert_eq!(who(&health, &[]).await, Ok("a"));
        }
        assert_eq!(*seen.borrow(), [a.addr.to_string()]);

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
    });
}
