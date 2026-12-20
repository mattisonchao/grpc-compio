//! The client data path without a channel: a fake management server, the
//! resolver, every xDS policy, picks routed with a hand-made cluster
//! selection, and the load those calls make reported over LRS. Runs on
//! compio and under the deterministic runtime.

use std::rc::Rc;

use grpc_compio::client::lb::OverrideHost;
use grpc_compio::client::resolver::NameResolver;
use grpc_compio::rt;

use crate::lb::LoadStore;
use crate::lb::testing::ChannelSim;
use crate::lrs::LrsClient;
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::service::load_stats::v3::LoadStatsResponse;
use crate::resolver::XdsResolver;
use crate::resource::ResourceType;
use crate::resource::cluster::tests::eds_cluster;
use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
use crate::resource::testutil::any;
use crate::testing::*;

const L: ResourceType = ResourceType::Listener;
const R: ResourceType = ResourceType::RouteConfiguration;
const C: ResourceType = ResourceType::Cluster;
const E: ResourceType = ResourceType::ClusterLoadAssignment;

/// c1 reports load to the server and takes one call at a time.
fn reporting_cluster() -> prost_types::Any {
    let mut c = eds_cluster("c1", "");
    c.lrs_server = Some(core_pb::ConfigSource {
        config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Self_(
            Default::default(),
        )),
        ..Default::default()
    });
    c.circuit_breakers = Some(cluster_pb::CircuitBreakers {
        thresholds: vec![cluster_pb::circuit_breakers::Thresholds {
            max_requests: Some(1),
            ..Default::default()
        }],
        ..Default::default()
    });
    any("envoy.config.cluster.v3.Cluster", &c)
}

/// c2's only endpoint is unhealthy: its priority fails.
fn unhealthy_endpoints() -> prost_types::Any {
    let mut e = lb_endpoint("10.0.2.1", 80);
    e.health_status = core_pb::HealthStatus::Unhealthy as i32;
    any(
        "envoy.config.endpoint.v3.ClusterLoadAssignment",
        &cla("c2", vec![locality("z", 0, 1, vec![e])]),
    )
}

#[test]
fn routes_balance_and_report() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(
            R,
            "rc",
            route_config("rc", &[("/lrs/", "c1"), ("/agg/", "agg")]),
        );
        store.set(C, "c1", reporting_cluster());
        store.set(E, "c1", endpoints("c1", &["10.0.1.1:80"]));
        store.set(C, "agg", aggregate_cluster("agg", &["c2", "c3"]));
        store.set(C, "c2", cluster("c2"));
        store.set(E, "c2", unhealthy_endpoints());
        store.set(C, "c3", cluster("c3"));
        store.set(E, "c3", endpoints("c3", &["10.0.3.1:80", "10.0.3.2:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let loads = Rc::new(LoadStore::default());
        let lrs = LrsClient::start_with_backoff(
            &client,
            loads.clone(),
            std::time::Duration::from_millis(50),
        );
        let mut lrs_stream = fake.next_lrs_stream().await;
        lrs_stream.request().await;
        lrs_stream.respond(LoadStatsResponse {
            clusters: vec!["c1".into()],
            load_reporting_interval: Some(prost_types::Duration {
                seconds: 0,
                nanos: 100_000_000,
            }),
            ..Default::default()
        });
        // The first report means the response is applied.
        lrs_stream.request().await;

        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();
        let routes = resolver.routes.clone().unwrap();
        let sim = ChannelSim::new(&update, loads.clone());

        // The aggregate fails over past c2 (no usable endpoint) to c3.
        for _ in 0..4 {
            let (addr, p) = sim.call(&routes, "/agg/M", |_| {}).unwrap();
            assert!(addr.starts_with("10.0.3."), "{addr}");
            p.tracker.finish(true);
        }

        // c1 takes one call at a time; the second is dropped and reported.
        let (addr, first) = sim.call(&routes, "/lrs/M", |_| {}).unwrap();
        assert_eq!(addr, "10.0.1.1:80");
        let err = sim.call(&routes, "/lrs/M", |_| {}).unwrap_err();
        assert!(err.contains("in flight, its limit"), "{err}");
        first.tracker.finish(false);
        let (_, second) = sim.call(&routes, "/lrs/M", |_| {}).unwrap();
        second.tracker.finish(true);

        // A session pinned to c3's second endpoint sticks to it.
        for _ in 0..3 {
            let (addr, p) = sim
                .call(&routes, "/agg/M", |ext| {
                    ext.insert(OverrideHost("10.0.3.2:80".into()));
                })
                .unwrap();
            assert_eq!(addr, "10.0.3.2:80");
            p.tracker.finish(true);
        }

        // The load of c1 reaches the server; c3 was not asked for.
        let mut totals = (0, 0, 0, 0);
        for _ in 0..50 {
            if totals.2 >= 2 && totals.3 >= 1 {
                break;
            }
            for c in lrs_stream.request().await.cluster_stats {
                assert_eq!(c.cluster_name, "c1");
                totals.3 += c.total_dropped_requests;
                for l in c.upstream_locality_stats {
                    totals.0 += l.total_successful_requests;
                    totals.1 += l.total_error_requests;
                    totals.2 += l.total_issued_requests;
                }
            }
        }
        assert_eq!(totals, (1, 1, 2, 1));

        drop((resolver, lrs, client, sim));
        fake.shutdown().await;
    });
}
