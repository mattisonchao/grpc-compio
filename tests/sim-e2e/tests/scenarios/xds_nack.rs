//! `grpc.xds.update` (#115): a client that rejects an xDS update keeps
//! serving from the configuration it had, and takes the next good one.

use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt::sim::Cluster;
use grpc_compio::rt::sim::fault::{self, Fault, Rule, Site};
use grpc_compio::server::Server;
use grpc_compio::{Status, rt};
use grpc_compio_xds::bootstrap::Bootstrap;
use grpc_compio_xds::client::XdsClient;
use grpc_compio_xds::control_plane::{AdsServer, Scenario, Store};
use grpc_compio_xds::lb::LoadStore;
use grpc_compio_xds::resolver::XdsResolver;

use crate::cluster::{router, who};

/// Service `svc` routes everything to cluster `a`, whose endpoints are
/// `addrs`.
fn scenario(addrs: &[std::net::SocketAddr]) -> Scenario {
    let addrs: Vec<String> = addrs.iter().map(|a| format!("\"{a}\"")).collect();
    Scenario::from_json(&format!(
        r#"{{
          "listeners": [{{"name": "svc", "route_config": "rc"}}],
          "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"],
            "routes": [{{"prefix": "/", "cluster": "a"}}]}}]}}],
          "clusters": [{{"name": "a"}}],
          "endpoints": [{{"name": "a", "addresses": [{}]}}]
        }}"#,
        addrs.join(", ")
    ))
    .unwrap()
}

/// Which backend node answers `channel` within 30 s, retrying while the
/// resources arrive.
async fn answering(channel: &Channel) -> u64 {
    for _ in 0..300 {
        if let Ok(who) = who(channel).await {
            return who.node;
        }
        rt::sleep(Duration::from_millis(100)).await;
    }
    panic!("no backend answered");
}

#[test]
fn a_rejected_update_keeps_the_old_endpoints_until_the_next() {
    rt::test(|| async {
        let backends = Cluster::builder()
            .nodes(2)
            .name("be")
            .start(router)
            .await
            .unwrap();
        let (be0, be1) = (backends[0].addr(), backends[1].addr());
        let store = Store::from_scenario(&scenario(&[be0]));
        let control_plane = Cluster::builder()
            .nodes(1)
            .name("cp")
            .start({
                let store = store.clone();
                move |_| {
                    let store = store.clone();
                    async move { Server::builder().add_service(AdsServer::new(store)) }
                }
            })
            .await
            .unwrap();
        let bootstrap = Bootstrap::from_json(&format!(
            r#"{{"xds_servers": [{{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}],
                 "server_features": ["xds_v3"]}}], "node": {{"id": "sim"}}}}"#,
            control_plane[0].addr()
        ))
        .unwrap();
        let client = XdsClient::new(bootstrap);
        let resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let resolver = resolver.load_store(Rc::new(LoadStore::default()));
        let channel = Channel::balance_with(
            Endpoint::from_static("http://xds.invalid"),
            resolver,
            Policy::default(),
        );
        assert_eq!(answering(&channel).await, 0);

        // The next update, cluster `a` moving to node 1, is rejected: every
        // response of it (the store sends each resource type).
        let rejected = Status::invalid_argument("injected rejection");
        let rule = fault::inject(Rule::new(Site::XdsUpdate, Fault::Status(rejected))).unwrap();
        store.replace(&scenario(&[be1]));
        rt::sleep(Duration::from_secs(2)).await;
        for _ in 0..10 {
            assert_eq!(
                who(&channel).await.unwrap().node,
                0,
                "the old endpoints serve on"
            );
        }
        let nacked = client
            .dump()
            .await
            .into_iter()
            .filter_map(|resource| resource.nack)
            .any(|(details, _)| details.contains("injected rejection"));
        assert!(nacked, "the client reports the rejection");
        assert!(fault::remove(rule));

        // The next update is taken: node 1 answers.
        store.replace(&scenario(&[be0, be1]));
        let mut reached_one = false;
        for _ in 0..300 {
            if who(&channel).await.is_ok_and(|w| w.node == 1) {
                reached_one = true;
                break;
            }
            rt::sleep(Duration::from_millis(100)).await;
        }
        assert!(reached_one, "the next update reached the channel");
    });
}
