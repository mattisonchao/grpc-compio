//! Filters and drops: the composite filter (gRFC A103), drops, and the GCP authentication filter (gRFC A83).

#[allow(clippy::wildcard_imports)]
use super::*;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::lb::Policy;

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
        let channel = Channel::balance_with(
            Endpoint::from_static("http://svc"),
            WithRegistry::new(
                XdsResolver::new(&client, "xds:///svc").unwrap(),
                lb::registry(Rc::new(LoadStore::default())),
            ),
            Policy::default(),
        );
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
        let channel = Channel::balance_with(
            Endpoint::from_static("http://svc"),
            WithRegistry::new(
                XdsResolver::new(&client, "xds:///svc").unwrap(),
                lb::registry(Rc::new(LoadStore::default())),
            ),
            Policy::default(),
        );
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
        let channel = Channel::balance_with(
            Endpoint::from_static("http://svc"),
            WithRegistry::new(
                XdsResolver::new(&client, "xds:///svc")
                    .unwrap()
                    .gcp_metadata_server(http::Uri::from_static("http://127.0.0.1:1")),
                lb::registry(Rc::new(LoadStore::default())),
            ),
            Policy::default(),
        );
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
