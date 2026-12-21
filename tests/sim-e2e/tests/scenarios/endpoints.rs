//! `rt::sim::Endpoints`: channels follow endpoints that change mid-run.

use std::collections::BTreeMap;
use std::time::Duration;

use grpc_compio::client::Channel;
use grpc_compio::rt::sim::{Cluster, Endpoints};
use grpc_compio::rt::{self};
use grpc_compio::{Code, Request};

use crate::cluster::{Ask, ClientCodec, router, who};

const ROUND_ROBIN: &str = r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#;
const PICK_FIRST: &str = r#"{"loadBalancingConfig": [{"pick_first": {}}]}"#;

/// Which nodes answer `calls` calls on `channel`, and how often.
async fn spread(channel: &Channel, calls: usize) -> BTreeMap<u64, usize> {
    let mut seen = BTreeMap::new();
    for _ in 0..calls {
        if let Ok(who) = who(channel).await {
            *seen.entry(who.node).or_default() += 1;
        }
    }
    seen
}

/// Calls until exactly the nodes in `want` answer, each at least once in a
/// row of `3 * want.len()` calls.
async fn until_only(channel: &Channel, want: &[u64]) {
    let settled = rt::timeout(Duration::from_secs(60), async {
        loop {
            let seen = spread(channel, 3 * want.len()).await;
            if seen.keys().copied().eq(want.iter().copied()) {
                return;
            }
            rt::sleep(Duration::from_millis(100)).await;
        }
    });
    assert!(settled.await.is_ok(), "never settled on {want:?}");
}

#[test]
fn round_robin_follows_endpoints_added_and_removed() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(3)
            .name("rr")
            .start(router)
            .await
            .unwrap();
        let endpoints = Endpoints::new();
        endpoints.set([(&cluster[0], 1), (&cluster[1], 1)]);
        let channel = endpoints.channel(ROUND_ROBIN).unwrap();
        until_only(&channel, &[0, 1]).await;

        endpoints.add(&cluster[2], 1);
        until_only(&channel, &[0, 1, 2]).await;
        assert!(endpoints.remove(&cluster[0]));
        assert!(!endpoints.remove(&cluster[0]));
        until_only(&channel, &[1, 2]).await;
        // Adding one that is there reweights it.
        endpoints.add(&cluster[1], 5);
        assert_eq!(
            endpoints.current(),
            [(cluster[1].addr(), 5), (cluster[2].addr(), 1)]
        );
        assert!(format!("{endpoints:?}").contains("Endpoints"));
    });
}

#[test]
fn pick_first_fails_over_when_its_endpoint_goes() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(2)
            .name("pf")
            .start(router)
            .await
            .unwrap();
        let endpoints = Endpoints::new();
        endpoints.set([(cluster[0].addr(), 1), (cluster[1].addr(), 1)]);
        let channel = endpoints.channel(PICK_FIRST).unwrap();
        until_only(&channel, &[0]).await;

        // Removed from the resolution: the channel moves to the other.
        endpoints.remove(&cluster[0]);
        until_only(&channel, &[1]).await;
        // Back, and the one in use crashes: it fails over again.
        endpoints.set([(&cluster[1], 1), (&cluster[0], 1)]);
        cluster[1].kill();
        until_only(&channel, &[0]).await;
    });
}

#[test]
fn ring_hash_follows_reweighted_endpoints() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(2)
            .name("ring")
            .start(router)
            .await
            .unwrap();
        let endpoints = Endpoints::new();
        endpoints.set([(&cluster[0], 1), (&cluster[1], 1)]);
        // Each call hashes on its own key (gRFC A76): without one, ring_hash
        // takes the first ready endpoint.
        let config = r#"{"loadBalancingConfig":
            [{"ring_hash_experimental": {"requestHashHeader": "x-key"}}]}"#;
        let channel = endpoints.channel(config).unwrap();
        let spread = |channel: Channel, calls: usize| async move {
            let mut seen = BTreeMap::new();
            for _ in 0..calls {
                let mut request = Request::new(Ask { sleep_ms: 0 });
                request.set_timeout(Duration::from_secs(2));
                let key = compio_sim::rand::u64().to_string();
                request.metadata_mut().insert("x-key", key.parse().unwrap());
                let answer = grpc_compio::client::Grpc::new(channel.clone())
                    .unary(request, "/test.Who/Who", ClientCodec::default())
                    .await;
                if let Ok(who) = answer {
                    *seen.entry(who.into_inner().node).or_default() += 1;
                }
            }
            seen
        };
        let share_of_0 = |seen: BTreeMap<u64, usize>| {
            let total: usize = seen.values().sum();
            *seen.get(&0).unwrap_or(&0) as f64 / total.max(1) as f64
        };
        let even = share_of_0(spread(channel.clone(), 200).await);
        assert!(endpoints.reweight(&cluster[0], 9));
        assert!(!endpoints.reweight(std::net::SocketAddr::new(cluster[1].addr().ip(), 1), 9));
        rt::sleep(Duration::from_secs(1)).await;
        let heavy = share_of_0(spread(channel.clone(), 200).await);
        assert!(heavy > even + 0.2, "node 0 took {even:.2}, then {heavy:.2}");
    });
}

#[test]
fn a_failed_resolution_keeps_the_endpoints_the_channel_had() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(1)
            .name("lost")
            .start(router)
            .await
            .unwrap();
        let endpoints = Endpoints::new();
        endpoints.set([(&cluster[0], 1)]);
        let channel = endpoints.channel(ROUND_ROBIN).unwrap();
        until_only(&channel, &[0]).await;
        endpoints.fail("the source is down");
        rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(who(&channel).await.unwrap().node, 0);

        // A channel that never had endpoints fails its calls.
        let empty = Endpoints::new();
        empty.fail("never resolved");
        let none = empty.channel(ROUND_ROBIN).unwrap();
        let mut request = Request::new(Ask { sleep_ms: 0 });
        request.set_timeout(Duration::from_secs(2));
        let failed = grpc_compio::client::Grpc::new(none)
            .unary(request, "/test.Who/Who", ClientCodec::default())
            .await
            .unwrap_err();
        assert!(
            matches!(failed.code(), Code::Unavailable | Code::DeadlineExceeded),
            "{failed:?}"
        );
        // A bad policy is an error.
        assert!(
            empty
                .channel(r#"{"loadBalancingConfig": [{"nope": {}}]}"#)
                .is_err()
        );
    });
}
