//! The resolver against a fake management server, with its update driven
//! through the xDS policies as a channel would. Runs on compio and on
//! compio-sim.

use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::client::__internal::{EndpointLabels, Locality};
use grpc_compio::client::__internal::{
    EndpointState, LoadBalancer, Output, PickArgs, PickResult, PickerUpdate, Update,
};
use grpc_compio::client::__internal::{NameResolver, ResolverUpdate};
use grpc_compio::client::lb::SubchannelState;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::metrics::BACKEND_SERVICE;
use grpc_compio::rt;

use super::*;
use crate::lb::{ClusterSelection, LoadStore, registry};
use crate::resource::ResourceType;
use crate::testing::*;

const L: ResourceType = ResourceType::Listener;
const R: ResourceType = ResourceType::RouteConfiguration;
const C: ResourceType = ResourceType::Cluster;
const E: ResourceType = ResourceType::ClusterLoadAssignment;

#[test]
fn targets() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        assert!(XdsResolver::new(&client, "dns:///x").is_err());
        assert!(XdsResolver::new(&client, "xds:///").is_err());
        let e = XdsResolver::new(&client, "xds://known").unwrap_err();
        assert!(e.to_string().contains("no path after the authority"), "{e}");
        let e = XdsResolver::new(&client, "xds://nope/svc").unwrap_err();
        assert!(e.to_string().contains("not in the bootstrap"), "{e}");
        XdsResolver::new(&client, "xds:///svc").unwrap();
        let r = XdsResolver::new(&client, "xds://known/svc").unwrap();
        assert_eq!(format!("{r:?}"), "XdsResolver { .. }");
        drop(r);
        drop(client);
        fake.shutdown().await;
    });
}

/// The policy a channel builds from an update, and its endpoints.
struct Channelish {
    lb: Box<dyn LoadBalancer>,
    state: Option<PickerUpdate>,
    endpoints: Vec<EndpointState>,
}

impl Channelish {
    fn new(update: &ResolverUpdate) -> Self {
        let registry = registry(Rc::new(LoadStore::default()));
        let config = registry
            .parse_json(
                &serde_json::from_str::<serde_json::Value>(update.service_config.as_ref().unwrap())
                    .unwrap()["loadBalancingConfig"]
                    .to_string(),
            )
            .unwrap();
        let endpoints: Vec<EndpointState> = update
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let mut e = EndpointState::new(i as u64, r.addresses[0].to_string());
                e.addresses = r.addresses.clone().into();
                e.weight = r.weight;
                e.path = r.path.clone();
                e.attributes = r.attributes.clone();
                e
            })
            .collect();
        let mut lb = config.build(&grpc_compio::client::__internal::BuildContext::detached(1));
        let mut out = Output::default();
        lb.update(
            Update::new(Ok(endpoints.clone()), config),
            std::time::Instant::now(),
            &mut out,
        )
        .unwrap();
        let mut c = Channelish {
            lb,
            state: out.state,
            endpoints,
        };
        let ids: Vec<u64> = c.endpoints.iter().map(|e| e.id).collect();
        for id in ids {
            let mut out = Output::default();
            c.lb.endpoint_state(
                id,
                &SubchannelState::Ready,
                std::time::Instant::now(),
                &mut out,
            );
            if out.state.is_some() {
                c.state = out.state;
            }
        }
        c
    }

    /// The address a call to `path` goes to, routed by `selector`.
    fn call(&self, selector: &XdsConfigSelector, path: &str) -> Result<String, String> {
        let md = MetadataMap::new();
        let route = selector
            .routes
            .route(path, &md, 0, &mut || 0)
            .map_err(|s| s.message().to_owned())?;
        let mut ext = http::Extensions::new();
        ext.insert(ClusterSelection(Arc::from(&*route.child)));
        match self
            .state
            .as_ref()
            .unwrap()
            .picker
            .pick(&PickArgs::new(path, &md, &ext))
        {
            PickResult::Ready(p) => {
                Ok(self.endpoints[p.endpoint as usize].addresses[0].to_string())
            }
            PickResult::Fail(s) => Err(s.message().to_owned()),
            other => Err(format!("{other:?}")),
        }
    }
}

fn selector(r: &XdsResolver) -> XdsConfigSelector {
    XdsConfigSelector::new(r.routes.clone().expect("an update"), 0)
}

#[test]
fn listener_to_picks() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(
            R,
            "rc",
            route_config("rc", &[("/a/", "c1"), ("/gone/", "missing"), ("/", "c2")]),
        );
        store.set(C, "c1", cluster("c1"));
        store.set(C, "c2", cluster("c2"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        store.set(E, "c2", endpoints("c2", &["10.0.0.2:80", "10.0.0.3:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();

        let mut paths: Vec<Vec<String>> = update
            .endpoints
            .iter()
            .map(|e| e.path.iter().map(|p| p.to_string()).collect())
            .collect();
        paths.sort();
        assert_eq!(
            paths,
            vec![
                vec!["cluster:c1", "c1[child0]"],
                vec!["cluster:c2", "c2[child0]"],
                vec!["cluster:c2", "c2[child0]"],
            ]
        );
        assert!(
            update
                .endpoints
                .iter()
                .all(|e| e.attributes.get::<Locality>().is_some())
        );
        let sc: serde_json::Value =
            serde_json::from_str(update.service_config.as_ref().unwrap()).unwrap();
        let children =
            &sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]["children"];
        // Each endpoint's subchannel labels its metrics with its leaf
        // cluster (gRFC A94), the cluster cluster_impl labels calls with
        // (A89), and cds labels its policies with.
        for e in &update.endpoints {
            let labels = e.attributes.get::<EndpointLabels>().expect("labels");
            let backend = labels.label(BACKEND_SERVICE).unwrap();
            let child = &*e.path[0];
            assert_eq!(child, format!("cluster:{backend}"));
            let cds = &children[child]["childPolicy"][0]["cds_experimental"];
            assert_eq!(cds["backendService"], backend);
            let priority = &cds["childPolicy"][0]["priority_experimental"]["children"][&*e.path[1]];
            let imp = &priority["config"][0]["xds_cluster_impl_experimental"];
            assert_eq!(imp["cluster"], backend);
        }
        assert!(
            children["cluster:missing"]["childPolicy"][0]["cds_experimental"]["error"]
                .as_str()
                .unwrap()
                .contains("does not exist")
        );

        let ch = Channelish::new(&update);
        let sel = selector(&resolver);
        assert_eq!(ch.call(&sel, "/a/M").unwrap(), "10.0.0.1:80");
        let b = ch.call(&sel, "/b/M").unwrap();
        assert!(b == "10.0.0.2:80" || b == "10.0.0.3:80", "{b}");
        let e = ch.call(&sel, "/gone/M").unwrap_err();
        assert!(
            e.contains("cluster missing") && e.contains("does not exist"),
            "{e}"
        );

        // An endpoint change reaches the next update.
        store.set(E, "c1", endpoints("c1", &["10.0.0.9:80"]));
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        let ch = Channelish::new(&update);
        assert_eq!(
            ch.call(&selector(&resolver), "/a/M").unwrap(),
            "10.0.0.9:80"
        );

        // A missing listener fails resolution.
        store.remove(L, "svc");
        let err = rt::timeout(WAIT, resolver.next())
            .await
            .unwrap()
            .unwrap_err();
        assert!(err.message().contains("listener does not exist"), "{err:?}");

        drop((resolver, client));
        fake.shutdown().await;
    });
}

fn children_of(u: &ResolverUpdate) -> Vec<String> {
    let sc: serde_json::Value = serde_json::from_str(u.service_config.as_ref().unwrap()).unwrap();
    let mut c: Vec<String> =
        sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]["children"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
    c.sort();
    c
}

#[test]
fn clusters_stay_while_calls_use_them() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/a/", "c1"), ("/", "c2")]));
        store.set(C, "c1", cluster("c1"));
        store.set(C, "c2", cluster("c2"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        store.set(E, "c2", endpoints("c2", &["10.0.0.2:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(children_of(&update), ["cluster:c1", "cluster:c2"]);

        // A call routed to c2 is in flight; the channel moves on from the
        // update that routed it.
        let md = MetadataMap::new();
        let call = selector(&resolver)
            .routes
            .route("/b/M", &md, 0, &mut || 0)
            .unwrap();
        assert_eq!(call.cluster_ref.as_ref().unwrap().child(), "cluster:c2");
        drop(update);

        // c2 leaves the routes but stays for the call.
        store.set(R, "rc", route_config("rc", &[("/", "c1")]));
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(children_of(&update), ["cluster:c1", "cluster:c2"]);
        assert_eq!(update.endpoints.len(), 2);
        drop(update);

        // The call ends: the resolver publishes without c2.
        drop(call);
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(children_of(&update), ["cluster:c1"]);
        assert_eq!(update.endpoints.len(), 1);

        drop((resolver, client));
        fake.shutdown().await;
    });
}

#[test]
fn logical_dns_clusters_resolve_again_on_request() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/", "dns")]));
        store.set(C, "dns", dns_cluster("dns", "localhost", 8080));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(children_of(&update), ["cluster:dns"]);
        let sc: serde_json::Value =
            serde_json::from_str(update.service_config.as_ref().unwrap()).unwrap();
        let cds = &sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]["children"]["cluster:dns"]
            ["childPolicy"][0]["cds_experimental"];
        assert_eq!(cds["cluster"], "dns");
        // Endpoints come from the runtime's DNS, under the DNS priority.
        assert!(
            update.endpoints.iter().all(|e| e
                .path
                .iter()
                .map(|p| p.to_string())
                .collect::<Vec<_>>()
                == ["cluster:dns", "dns[child0]"])
        );

        // A re-resolution request gives a fresh update without a config
        // change.
        resolver.resolve_now();
        let again = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(children_of(&again), ["cluster:dns"]);

        drop((resolver, client));
        fake.shutdown().await;
    });
}

/// Routes `/rls/` to the RLS plugin "rls" and everything else to `c1`.
fn rls_route_config() -> prost_types::Any {
    rls_route_config_for("rls.example.com:443")
}

/// The route config with an RLS plugin whose lookup service is `lookup`.
pub(super) fn rls_route_config_for(lookup: &str) -> prost_types::Any {
    rls_route_config_with(super::rls::tests::spec_bytes(lookup))
}

/// The route config with an RLS plugin whose config is `config`.
fn rls_route_config_with(config: Vec<u8>) -> prost_types::Any {
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::config::route::v3 as r;
    let route = |prefix: &str, spec: r::route_action::ClusterSpecifier| r::Route {
        r#match: Some(r::RouteMatch {
            path_specifier: Some(r::route_match::PathSpecifier::Prefix(prefix.into())),
            ..Default::default()
        }),
        action: Some(r::route::Action::Route(r::RouteAction {
            cluster_specifier: Some(spec),
            ..Default::default()
        })),
        ..Default::default()
    };
    let rc = r::RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![r::VirtualHost {
            name: "vh".into(),
            domains: vec!["*".into()],
            routes: vec![
                route(
                    "/rls/",
                    r::route_action::ClusterSpecifier::ClusterSpecifierPlugin("rls".into()),
                ),
                route("/", r::route_action::ClusterSpecifier::Cluster("c1".into())),
            ],
            ..Default::default()
        }],
        cluster_specifier_plugins: vec![r::ClusterSpecifierPlugin {
            extension: Some(core_pb::TypedExtensionConfig {
                name: "rls".into(),
                typed_config: Some(prost_types::Any {
                    type_url: "type.googleapis.com/grpc.lookup.v1.RouteLookupClusterSpecifier"
                        .into(),
                    value: config,
                }),
            }),
            is_optional: false,
        }],
        ..Default::default()
    };
    crate::resource::testutil::any("envoy.config.route.v3.RouteConfiguration", &rc)
}

fn rls_child(u: &ResolverUpdate) -> serde_json::Value {
    let sc: serde_json::Value = serde_json::from_str(u.service_config.as_ref().unwrap()).unwrap();
    sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]["children"]
        ["cluster_specifier_plugin:rls"]["childPolicy"][0]["rls_experimental"]
        .clone()
}

#[test]
fn rls_targets_subscribed_at_call_time() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", rls_route_config());
        store.set(C, "c1", cluster("c1"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        store.set(C, "target-a", cluster("target-a"));
        store.set(
            E,
            "target-a",
            endpoints("target-a", &["10.0.7.1:80", "10.0.7.2:80"]),
        );
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(
            children_of(&update),
            ["cluster:c1", "cluster_specifier_plugin:rls"]
        );
        let rls = rls_child(&update);
        assert_eq!(
            rls["routeLookupConfig"]["lookupService"],
            "rls.example.com:443"
        );
        assert_eq!(rls["childPolicyConfigTargetFieldName"], "cluster");
        assert_eq!(
            rls["childPolicy"],
            serde_json::json!([{"cds_experimental": {"trees": {}}}])
        );

        // RLS returns target-a: the policy subscribes it, and the next
        // update carries its tree and endpoints under the plugin.
        let dynamic = resolver.dynamic_clusters();
        let sub = dynamic.subscribe("target-a");
        let update = loop {
            let u = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
            if !rls_child(&u)["childPolicy"][0]["cds_experimental"]["trees"]["target-a"].is_null() {
                break u;
            }
        };
        let tree = &rls_child(&update)["childPolicy"][0]["cds_experimental"]["trees"]["target-a"];
        assert!(
            tree["childPolicy"][0]["priority_experimental"].is_object(),
            "{tree}"
        );
        let mut under: Vec<Vec<String>> = update
            .endpoints
            .iter()
            .filter(|e| &*e.path[0] == "cluster_specifier_plugin:rls")
            .map(|e| e.path.iter().map(|p| p.to_string()).collect())
            .collect();
        under.sort();
        assert_eq!(
            under,
            vec![
                vec![
                    "cluster_specifier_plugin:rls",
                    "target-a",
                    "target-a[child0]"
                ],
                vec![
                    "cluster_specifier_plugin:rls",
                    "target-a",
                    "target-a[child0]"
                ],
            ]
        );

        // The cds child a target gets (RLS fills in "cluster") runs the
        // tree: built through the xDS registry, it takes the endpoints.
        let mut cds = rls_child(&update)["childPolicy"][0].clone();
        cds["cds_experimental"]["cluster"] = serde_json::json!("target-a");
        crate::lb::registry(Rc::new(LoadStore::default()))
            .parse(&serde_json::json!([cds]))
            .unwrap();

        // Unsubscribed: gone from the next update.
        drop(sub);
        let update = loop {
            let u = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
            if rls_child(&u)["childPolicy"][0]["cds_experimental"]["trees"]["target-a"].is_null() {
                break u;
            }
        };
        assert!(
            update
                .endpoints
                .iter()
                .all(|e| &*e.path[0] != "cluster_specifier_plugin:rls")
        );

        drop((resolver, client));
        fake.shutdown().await;
    });
}

/// An RLS plugin whose config cannot be decoded gets no cluster manager
/// child; the clusters still do.
#[test]
fn an_unusable_rls_plugin_gets_no_child() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", rls_route_config_with(vec![0xff]));
        store.set(C, "c1", cluster("c1"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        assert_eq!(children_of(&update), ["cluster:c1"]);
        drop((resolver, client));
        fake.shutdown().await;
    });
}

/// An RLS target that does not exist gets its error in place of a tree.
#[test]
fn a_missing_rls_target_is_an_error_tree() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", rls_route_config());
        store.set(C, "c1", cluster("c1"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();

        let dynamic = resolver.dynamic_clusters();
        let _sub = dynamic.subscribe("missing");
        let tree = loop {
            let u = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
            let t = rls_child(&u)["childPolicy"][0]["cds_experimental"]["trees"]["missing"].clone();
            if !t.is_null() {
                break t;
            }
        };
        let error = tree["error"].as_str().unwrap_or_default();
        assert!(error.contains("does not exist"), "{tree}");

        drop((_sub, resolver, client));
        fake.shutdown().await;
    });
}

/// Stateful session filters need a cookie and a call routed to a cluster;
/// other filters add nothing but the cluster hold.
#[test]
fn session_filters_need_a_cookie_and_a_cluster() {
    use grpc_compio::client::__internal::ConfigSelector;

    use crate::config::XdsConfig;
    use crate::config::dependencies::tests as deps;
    use crate::resource::filter::SessionCookie;
    use crate::resource::listener::{HttpFilter, HttpFilterConfig, RouteSource};
    use crate::resource::route::ClusterTarget;
    use crate::routing::RouteTable;

    let mut l = (*deps::listener("l", RouteSource::Rds("rc".into()))).clone();
    l.http_connection_manager.http_filters.splice(
        0..0,
        [
            HttpFilter {
                name: "no-cookie".into(),
                config: HttpFilterConfig::StatefulSession(None),
            },
            HttpFilter {
                name: "cookie".into(),
                config: HttpFilterConfig::StatefulSession(Some(SessionCookie {
                    name: "s".into(),
                    path: String::new(),
                    ttl: None,
                })),
            },
        ],
    );
    let rc = deps::route_config(
        "rc",
        vec![(
            &["*"],
            vec![
                deps::prefix_route("/rls/", deps::forward(ClusterTarget::Plugin("rls".into()))),
                deps::prefix_route("/", deps::forward(ClusterTarget::Cluster("c".into()))),
            ],
        )],
    );
    let sel = XdsConfigSelector::new(
        RouteTable::new(Rc::new(XdsConfig {
            listener: Rc::new(l),
            route_config: rc,
            virtual_host: 0,
            clusters: Default::default(),
            dynamic_clusters: Default::default(),
        })),
        0,
    );
    let md = MetadataMap::new();
    // To a cluster: the hold and the cookie's session filter.
    assert_eq!(sel.select("/x/M", &md).unwrap().filters.len(), 2);
    // To a plugin: the hold only.
    assert_eq!(sel.select("/rls/M", &md).unwrap().filters.len(), 1);
    let shown = format!("{sel:?}");
    assert!(shown.starts_with("XdsConfigSelector { routes: "), "{shown}");
}

#[test]
fn aggregate_clusters_label_each_endpoint_with_its_leaf() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/", "agg")]));
        // A leaf name with a bracket: the label comes from the tree, not
        // from parsing the priority child name.
        store.set(C, "agg", aggregate_cluster("agg", &["leaf[1]", "c2"]));
        store.set(C, "leaf[1]", cluster("leaf[1]"));
        store.set(C, "c2", cluster("c2"));
        store.set(E, "leaf[1]", endpoints("leaf[1]", &["10.0.0.1:80"]));
        store.set(E, "c2", endpoints("c2", &["10.0.0.2:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        let mut labels: Vec<(String, String)> = update
            .endpoints
            .iter()
            .map(|e| {
                let labels = e.attributes.get::<EndpointLabels>().expect("labels");
                (
                    e.addresses[0].to_string(),
                    labels.label(BACKEND_SERVICE).unwrap().to_owned(),
                )
            })
            .collect();
        labels.sort();
        assert_eq!(
            labels,
            [
                ("10.0.0.1:80".to_owned(), "leaf[1]".to_owned()),
                ("10.0.0.2:80".to_owned(), "c2".to_owned()),
            ]
        );
        // The aggregate's cds labels nothing: its policies serve two
        // backend services.
        let sc: serde_json::Value =
            serde_json::from_str(update.service_config.as_ref().unwrap()).unwrap();
        let cds = &sc["loadBalancingConfig"][0]["xds_cluster_manager_experimental"]["children"]["cluster:agg"]
            ["childPolicy"][0]["cds_experimental"];
        assert_eq!(cds["cluster"], "agg");
        assert!(cds.get("backendService").is_none(), "{cds}");
        drop((resolver, client));
        fake.shutdown().await;
    });
}
