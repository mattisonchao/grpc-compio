//! Real channels over the xDS resolver: calls routed by the config
//! selector through every xDS policy to backends, with the routes from a
//! fake management server. Runs on compio and on compio-sim.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::{Listener as TcpListener, ListenerOptions, Server};
use grpc_compio::{Code, Request};
use grpc_compio_health::pb::HealthCheckRequest;
use grpc_compio_health::pb::health_check_response::ServingStatus as Wire;
use grpc_compio_health::{HealthClient, HealthReporter, ServingStatus};

use crate::control_plane::{Scenario, Store};
use crate::lb::{self, LoadStore};
use crate::resolver::XdsResolver;
use crate::testing::*;

/// A backend whose health service says who it is: "who" is SERVING on
/// backend a and NOT_SERVING on backend b.
struct Backend {
    addr: SocketAddr,
    stop: Rc<Queue<()>>,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Backend {
    async fn start(who: ServingStatus) -> Backend {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let reporter = HealthReporter::new();
        reporter.set_service_status("who", who);
        let stop = Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                std::future::poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(
            Server::builder()
                .add_service(reporter.service().into_server())
                .serve_with_listener(listener, signal),
        );
        Backend {
            addr,
            stop,
            serving,
        }
    }

    async fn shutdown(self) {
        self.stop.close();
        let _ = rt::timeout(WAIT, self.serving).await;
    }
}

/// Which backend answered, or the call's status code.
async fn who(
    client: &HealthClient<Channel>,
    headers: &[(&'static str, &str)],
) -> Result<&'static str, Code> {
    let mut req = Request::new(HealthCheckRequest {
        service: "who".into(),
    });
    for (k, v) in headers {
        req.metadata_mut()
            .insert(*k, MetadataValue::try_from(*v).unwrap());
    }
    match rt::timeout(WAIT, client.check(req)).await.expect("in time") {
        Ok(r) => Ok(match Wire::try_from(r.into_inner().status).unwrap() {
            Wire::Serving => "a",
            _ => "b",
        }),
        Err(s) => Err(s.code()),
    }
}

fn scenario(a: SocketAddr, b: SocketAddr) -> Scenario {
    Scenario::from_json(&format!(
        r#"{{
          "listeners": [{{"name": "svc", "route_config": "rc",
                          "fault": {{"abort": {{"grpc_status": 14, "percent": 0}}}}}}],
          "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "a"}}], "cluster": "a"}},
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "split"}}],
              "weighted_clusters": {{"a": 1, "b": 3}}}},
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "fault"}}], "cluster": "a",
              "fault": {{"abort": {{"grpc_status": 14, "percent": 100}}}}}},
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "delay"}}], "cluster": "a",
              "fault": {{"delay": {{"fixed_ms": 1000, "percent": 100}}}}}},
            {{"prefix": "/", "cluster": "b"}}
          ]}}]}}],
          "clusters": [{{"name": "a"}}, {{"name": "b"}}],
          "endpoints": [{{"name": "a", "addresses": ["{a}"]}}, {{"name": "b", "addresses": ["{b}"]}}]
        }}"#
    ))
    .unwrap()
}

#[test]
fn calls_follow_the_xds_routes() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let b = Backend::start(ServingStatus::NotServing).await;
        let store = Store::from_scenario(&scenario(a.addr, b.addr));
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let loads = Rc::new(LoadStore::default());
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(loads))
        .build();
        let health = HealthClient::new(channel);

        // A route by header, and the default route.
        for _ in 0..3 {
            assert_eq!(who(&health, &[("x-route", "a")]).await, Ok("a"));
            assert_eq!(who(&health, &[]).await, Ok("b"));
        }

        // Weighted clusters 1:3.
        let mut seen = BTreeMap::new();
        for _ in 0..200 {
            *seen
                .entry(who(&health, &[("x-route", "split")]).await.unwrap())
                .or_insert(0) += 1;
        }
        let to_b = seen.get("b").copied().unwrap_or(0);
        assert!((120..=180).contains(&to_b), "{seen:?}");

        // Fault injection aborts every call on its route.
        assert_eq!(
            who(&health, &[("x-route", "fault")]).await,
            Err(Code::Unavailable)
        );

        // A fault delay holds the call, then lets it through ...
        let start = rt::now();
        assert_eq!(who(&health, &[("x-route", "delay")]).await, Ok("a"));
        assert!(rt::now() - start >= Duration::from_secs(1));
        // ... and counts against its deadline (gRFC A33).
        let mut req = Request::new(HealthCheckRequest {
            service: "who".into(),
        });
        req.metadata_mut()
            .insert("x-route", MetadataValue::try_from("delay").unwrap());
        req.set_timeout(Duration::from_millis(300));
        let start = rt::now();
        let err = rt::timeout(WAIT, health.check(req))
            .await
            .expect("in time")
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_secs(1));

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
        b.shutdown().await;
    });
}

/// Which backend answered, and the `set-cookie` of its response.
async fn who_with_cookie(
    client: &HealthClient<Channel>,
    cookie: Option<&str>,
) -> (&'static str, Option<String>) {
    let mut req = Request::new(HealthCheckRequest {
        service: "who".into(),
    });
    if let Some(c) = cookie {
        req.metadata_mut()
            .insert("cookie", MetadataValue::try_from(c).unwrap());
    }
    let r = rt::timeout(WAIT, client.check(req))
        .await
        .expect("in time")
        .expect("call succeeds");
    let set = r
        .metadata()
        .get("set-cookie")
        .map(|v| v.to_str().unwrap().to_owned());
    let who = match Wire::try_from(r.into_inner().status).unwrap() {
        Wire::Serving => "a",
        _ => "b",
    };
    (who, set)
}

/// The `name=value` part of a `set-cookie` header, as a request sends it.
fn cookie_of(set: &str) -> &str {
    set.split(';').next().unwrap()
}

#[test]
fn stateful_sessions_stick_to_their_endpoint() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let b = Backend::start(ServingStatus::NotServing).await;
        let scenario = Scenario::from_json(&format!(
            r#"{{
              "listeners": [{{"name": "svc", "route_config": "rc",
                              "session": {{"name": "grpc-session", "path": "/", "ttl_sec": 60}}}}],
              "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
                {{"prefix": "/", "cluster": "c"}}]}}]}}],
              "clusters": [{{"name": "c"}}],
              "endpoints": [{{"name": "c", "addresses": ["{}", "{}"]}}]
            }}"#,
            a.addr, b.addr
        ))
        .unwrap();
        let fake = Fake::serving(Store::from_scenario(&scenario)).await;
        let client = fake.client();
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
        let health = HealthClient::new(channel);

        // Without a cookie, round robin picks, and the response sets one.
        let (first, set) = who_with_cookie(&health, None).await;
        let set = set.expect("a set-cookie for a call without a session");
        assert!(set.starts_with("grpc-session="), "{set}");
        assert!(
            set.contains("Path=/") && set.contains("Max-Age=60"),
            "{set}"
        );

        // The cookie pins later calls, and its own endpoint sets no new one.
        for _ in 0..6 {
            assert_eq!(
                who_with_cookie(&health, Some(cookie_of(&set))).await,
                (first, None)
            );
        }

        // A cookie naming the other endpoint overrides the host.
        let (other, other_addr) = if first == "a" {
            ("b", b.addr)
        } else {
            ("a", a.addr)
        };
        let cookie = crate::resource::filter::SessionCookie {
            name: "grpc-session".into(),
            path: "/".into(),
            ttl: None,
        };
        let to_other = crate::session::set_cookie(&cookie, &[other_addr], "c");
        for _ in 0..3 {
            assert_eq!(
                who_with_cookie(&health, Some(cookie_of(&to_other))).await,
                (other, None)
            );
        }

        // A cookie for another cluster does not apply: picked anew, and
        // the response moves the session to this cluster.
        let elsewhere = crate::session::set_cookie(&cookie, &[other_addr], "elsewhere");
        let (_, set) = who_with_cookie(&health, Some(cookie_of(&elsewhere))).await;
        assert!(set.is_some());

        // A cookie naming an endpoint that is gone falls back to the
        // policy, and the response names the endpoint that served it.
        let gone = crate::session::set_cookie(&cookie, &["127.0.0.1:1".parse().unwrap()], "c");
        let (served, set) = who_with_cookie(&health, Some(cookie_of(&gone))).await;
        let set = set.expect("a new cookie");
        assert_eq!(
            who_with_cookie(&health, Some(cookie_of(&set))).await,
            (served, None)
        );

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
        b.shutdown().await;
    });
}

#[test]
fn an_eds_endpoint_answers_at_its_additional_address() {
    rt::test(|| async {
        // The endpoint's first address accepts connections but never
        // speaks HTTP/2; its additional address (gRFC A61) is a backend.
        let silent = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let a = Backend::start(ServingStatus::Serving).await;
        let scenario = Scenario::from_json(&format!(
            r#"{{
              "listeners": [{{"name": "svc", "route_config": "rc"}}],
              "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"],
                "routes": [{{"prefix": "/", "cluster": "a"}}]}}]}}],
              "clusters": [{{"name": "a"}}],
              "endpoints": [{{"name": "a", "addresses": [["{}", "{}"]]}}]
            }}"#,
            silent.local_addr().unwrap(),
            a.addr
        ))
        .unwrap();
        let fake = Fake::serving(Store::from_scenario(&scenario)).await;
        let client = fake.client();
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
        let health = HealthClient::new(channel);
        // One endpoint: the second address takes over after the 250 ms
        // attempt delay, well before the 20 s connect timeout.
        let start = rt::now();
        assert_eq!(who(&health, &[]).await, Ok("a"));
        assert!(rt::now() - start < Duration::from_secs(3));
        for _ in 0..3 {
            assert_eq!(who(&health, &[]).await, Ok("a"));
        }

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
    });
}

#[test]
fn virtual_hosts_match_the_channel_default_authority() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let b = Backend::start(ServingStatus::NotServing).await;
        let scenario = Scenario::from_json(&format!(
            r#"{{
              "listeners": [{{"name": "svc", "route_config": "rc"}}],
              "route_configs": [{{"name": "rc", "virtual_hosts": [
                {{"domains": ["svc"], "routes": [{{"prefix": "/", "cluster": "a"}}]}},
                {{"domains": ["*.example"], "routes": [{{"prefix": "/", "cluster": "b"}}]}}
              ]}}],
              "clusters": [{{"name": "a"}}, {{"name": "b"}}],
              "endpoints": [{{"name": "a", "addresses": ["{}"]}}, {{"name": "b", "addresses": ["{}"]}}]
            }}"#,
            a.addr, b.addr
        ))
        .unwrap();
        let fake = Fake::serving(Store::from_scenario(&scenario)).await;
        let client = fake.client();
        let channel = |endpoint: Endpoint, resolver: XdsResolver| {
            let channel = Channel::balanced(endpoint, resolver)
                .registry(lb::registry(Rc::new(LoadStore::default())))
                .build();
            HealthClient::new(channel)
        };

        // By default the service name picks the virtual host.
        let by_service = channel(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        );
        assert_eq!(who(&by_service, &[]).await, Ok("a"));

        // A channel whose calls carry another authority matches by it.
        let by_authority = channel(
            Endpoint::from_static("http://svc").authority("api.example".parse().unwrap()),
            XdsResolver::with_authority(&client, "xds:///svc", "api.example").unwrap(),
        );
        assert_eq!(who(&by_authority, &[]).await, Ok("b"));

        drop((by_service, by_authority, client));
        a.shutdown().await;
        b.shutdown().await;
        fake.shutdown().await;
    });
}

// gRFC A57: losing the management server is not a reason to fail calls.
// Once the channel has its configuration, it keeps using it while every
// stream to the server fails, for longer than the does-not-exist timeout.
// A channel that never got a configuration fails its calls, with the
// reason.
#[test]
fn calls_keep_working_while_the_management_server_is_unreachable() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let b = Backend::start(ServingStatus::NotServing).await;
        let fake = Fake::serving(Store::from_scenario(&scenario(a.addr, b.addr))).await;
        let gate = Gate::start(fake.addr(), GateMode::Pass).await;
        let channel = |client: &crate::client::XdsClient| {
            let channel = Channel::balanced(
                Endpoint::from_static("http://svc"),
                XdsResolver::new(client, "xds:///svc").unwrap(),
            )
            .registry(lb::registry(Rc::new(LoadStore::default())))
            .build();
            HealthClient::new(channel)
        };
        let client = client_builder(gate.addr()).build();
        let health = channel(&client);
        assert_eq!(who(&health, &[("x-route", "a")]).await, Ok("a"));
        assert_eq!(who(&health, &[]).await, Ok("b"));

        // The management server becomes unreachable.
        gate.set(GateMode::Refuse);
        gate.cut();
        let until = rt::now() + 5 * DNE;
        while rt::now() < until {
            assert_eq!(who(&health, &[("x-route", "a")]).await, Ok("a"));
            assert_eq!(who(&health, &[]).await, Ok("b"));
            rt::sleep(DNE / 3).await;
        }

        // A channel with nothing cached fails its calls.
        let other = client_builder(gate.addr()).build();
        let cold = channel(&other);
        let req = Request::new(HealthCheckRequest {
            service: "who".into(),
        });
        let err = rt::timeout(WAIT, cold.check(req))
            .await
            .expect("in time")
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err}");
        assert!(err.message().contains("xDS stream failed"), "{err}");

        drop((health, cold, client, other, gate));
        fake.shutdown().await;
        a.shutdown().await;
        b.shutdown().await;
    });
}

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
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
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
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc").proxy(None),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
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

/// gRFC A103: a client's composite filter runs the filters its matcher
/// picks by request header (here a fault that aborts), skips them, or fails
/// the call `UNAVAILABLE` when nothing matches; a route's override replaces
/// the matcher, and a filter clients don't run fails the call too.
#[test]
fn a_composite_filter_picks_filters_by_header() {
    use crate::pb::envoy::config::route::v3 as r;
    use crate::pb::envoy::extensions::common::matching::v3::ExtensionWithMatcherPerRoute;
    use crate::resource::ResourceType;
    use crate::resource::composite::tests::{
        etec, execute, extension, matcher, rbac_deny_all, skip,
    };
    use crate::resource::composite::{
        EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE, EXTENSION_WITH_MATCHER_TYPE,
    };
    use crate::resource::filter::tests::{abort_all, fault_any};
    use crate::resource::listener::tests::{hcm_rds, listener_pb};
    use crate::resource::testutil::any;
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let store = Store::from_scenario(
            &Scenario::from_json(&format!(
                r#"{{"clusters": [{{"name": "a"}}],
                    "endpoints": [{{"name": "a", "addresses": ["{}"]}}]}}"#,
                a.addr
            ))
            .unwrap(),
        );
        let mut hcm = hcm_rds("rc");
        hcm.http_filters.insert(
            0,
            crate::pb::envoy::extensions::filters::network::http_connection_manager::v3::HttpFilter {
                name: "composite".into(),
                config_type: Some(
                    crate::pb::envoy::extensions::filters::network::http_connection_manager::v3::http_filter::ConfigType::TypedConfig(any(
                        EXTENSION_WITH_MATCHER_TYPE,
                        &extension(Some(matcher(vec![
                            ("abort", execute(vec![etec("fault", fault_any(&abort_all(7)))], None)),
                            ("skip", skip()),
                        ]))),
                    )),
                ),
                ..Default::default()
            },
        );
        store.set(
            ResourceType::Listener,
            "svc",
            any(
                "envoy.config.listener.v3.Listener",
                &listener_pb("svc", &hcm),
            ),
        );
        // Routes: /grpc.health.v1.Health/ goes to "a"; the /rbac/ route's
        // override picks RBAC, a server filter.
        let route = |prefix: &str| r::Route {
            r#match: Some(r::RouteMatch {
                path_specifier: Some(r::route_match::PathSpecifier::Prefix(prefix.into())),
                ..Default::default()
            }),
            action: Some(r::route::Action::Route(r::RouteAction {
                cluster_specifier: Some(r::route_action::ClusterSpecifier::Cluster("a".into())),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut rbac_route = route("/grpc.health.v1.Health/");
        rbac_route
            .r#match
            .as_mut()
            .unwrap()
            .headers
            .push(r::HeaderMatcher {
                name: "x-route".into(),
                header_match_specifier: Some(
                    r::header_matcher::HeaderMatchSpecifier::PresentMatch(true),
                ),
                ..Default::default()
            });
        rbac_route.typed_per_filter_config.insert(
            "composite".into(),
            any(
                EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE,
                &ExtensionWithMatcherPerRoute {
                    xds_matcher: Some(matcher(vec![(
                        "rbac",
                        execute(vec![etec("authz", rbac_deny_all())], None),
                    )])),
                },
            ),
        );
        store.set(
            ResourceType::RouteConfiguration,
            "rc",
            any(
                "envoy.config.route.v3.RouteConfiguration",
                &r::RouteConfiguration {
                    name: "rc".into(),
                    virtual_hosts: vec![r::VirtualHost {
                        name: "vh".into(),
                        domains: vec!["*".into()],
                        routes: vec![rbac_route, route("/")],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ),
        );
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
        let health = HealthClient::new(channel);
        assert_eq!(who(&health, &[("x-mode", "skip")]).await, Ok("a"));
        assert_eq!(
            who(&health, &[("x-mode", "abort")]).await,
            Err(Code::PermissionDenied)
        );
        assert_eq!(who(&health, &[]).await, Err(Code::Unavailable));
        assert_eq!(
            who(&health, &[("x-route", "1"), ("x-mode", "rbac")]).await,
            Err(Code::Unavailable)
        );
        // The override's matcher replaced the filter's.
        assert_eq!(
            who(&health, &[("x-route", "1"), ("x-mode", "skip")]).await,
            Err(Code::Unavailable)
        );

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
    });
}

/// A call a cluster drops (EDS `drop_overloads`) fails at once even when it
/// waits for ready, as C++ drops do.
#[test]
fn drops_fail_wait_for_ready_calls() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let scenario = Scenario::from_json(&format!(
            r#"{{
              "listeners": [{{"name": "svc", "route_config": "rc"}}],
              "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"],
                "routes": [{{"prefix": "/", "cluster": "a"}}]}}]}}],
              "clusters": [{{"name": "a"}}],
              "endpoints": [{{"name": "a", "addresses": ["{}"],
                              "drops": [{{"category": "all", "per_million": 1000000}}]}}]
            }}"#,
            a.addr
        ))
        .unwrap();
        let fake = Fake::serving(Store::from_scenario(&scenario)).await;
        let client = fake.client();
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
        let health = HealthClient::new(channel);
        let mut req = Request::new(HealthCheckRequest {
            service: "who".into(),
        });
        req.set_wait_for_ready(true);
        let status = rt::timeout(WAIT, health.check(req))
            .await
            .expect("not queued")
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("dropped"), "{status:?}");

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
    });
}

/// gRFC A83: the GCP authentication filter attaches identity-token
/// credentials for the audience in the routed cluster's metadata (under
/// the filter's instance name). Over plaintext, the channel refuses them
/// (`UNAUTHENTICATED`) without fetching a token; clusters without the key
/// are untouched, and a value that isn't an audience fails the call.
#[cfg(feature = "gcp-authn")]
#[test]
fn the_gcp_authn_filter_attaches_the_clusters_audience() {
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::extensions::filters::http::gcp_authn::v3 as gcp_pb;
    use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;
    use crate::resource::ResourceType;
    use crate::resource::listener::tests::{hcm_rds, listener_pb};
    use crate::resource::testutil::any;
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        // One backend per cluster: the channel keeps one endpoint per address.
        let b = Backend::start(ServingStatus::NotServing).await;
        let c = Backend::start(ServingStatus::NotServing).await;
        let store = Store::from_scenario(
            &Scenario::from_json(&format!(
                r#"{{
                  "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
                    {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "json"}}], "cluster": "json"}},
                    {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "plain"}}], "cluster": "plain"}},
                    {{"prefix": "/", "cluster": "audience"}}
                  ]}}]}}],
                  "clusters": [{{"name": "plain"}}],
                  "endpoints": [{{"name": "audience", "addresses": ["{1}"]}},
                                {{"name": "json", "addresses": ["{2}"]}},
                                {{"name": "plain", "addresses": ["{0}"]}}]
                }}"#,
                a.addr, b.addr, c.addr
            ))
            .unwrap(),
        );
        let with_metadata = |name: &str, value: (&str, prost_types::Any)| {
            let mut cluster = crate::resource::cluster::tests::eds_cluster(name, "");
            cluster.metadata = Some(core_pb::Metadata {
                typed_filter_metadata: [(value.0.to_owned(), value.1)].into(),
                ..Default::default()
            });
            any("envoy.config.cluster.v3.Cluster", &cluster)
        };
        store.set(
            ResourceType::Cluster,
            "audience",
            with_metadata(
                "audience",
                (
                    "gcp",
                    any(
                        "envoy.extensions.filters.http.gcp_authn.v3.Audience",
                        &gcp_pb::Audience {
                            url: "https://backend.example.com".into(),
                            ..Default::default()
                        },
                    ),
                ),
            ),
        );
        store.set(
            ResourceType::Cluster,
            "json",
            with_metadata(
                "json",
                (
                    "gcp",
                    any(
                        "envoy.config.core.v3.Address",
                        &crate::resource::endpoint::tests::sock("10.0.0.1", 1),
                    ),
                ),
            ),
        );
        let mut hcm = hcm_rds("rc");
        hcm.http_filters.insert(
            0,
            hcm_pb::HttpFilter {
                name: "gcp".into(),
                config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                    "envoy.extensions.filters.http.gcp_authn.v3.GcpAuthnFilterConfig",
                    &gcp_pb::GcpAuthnFilterConfig::default(),
                ))),
                ..Default::default()
            },
        );
        store.set(
            ResourceType::Listener,
            "svc",
            any(
                "envoy.config.listener.v3.Listener",
                &listener_pb("svc", &hcm),
            ),
        );
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc")
                .unwrap()
                .gcp_metadata_server(http::Uri::from_static("http://127.0.0.1:1")),
        )
        .registry(lb::registry(Rc::new(LoadStore::default())))
        .build();
        let health = HealthClient::new(channel);
        assert_eq!(who(&health, &[("x-route", "plain")]).await, Ok("a"));
        assert_eq!(who(&health, &[]).await, Err(Code::Unauthenticated));
        assert_eq!(
            who(&health, &[("x-route", "json")]).await,
            Err(Code::Unavailable)
        );

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
        b.shutdown().await;
        c.shutdown().await;
    });
}
