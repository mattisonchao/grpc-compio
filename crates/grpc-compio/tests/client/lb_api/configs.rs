//! Service configs, resolver updates and the built-in policies: a registered policy, invalid configs, resolver errors, address order, wrr_locality and ring_hash.

use super::*;
use grpc_compio::client::__internal::WithRegistry;

#[test]
fn a_registered_policy_routes_by_attributes_and_extensions() {
    rt::test(|| async {
        let servers = backends(3).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            Policy::default(),
        );
        // The resolver's service config picks the policy; the first
        // known entry wins.
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"unknown": {}}, {"by_tag": {}}]}"#,
            )));
        let c = Client::new(channel.clone());
        for (want, id) in [(20, 2), (10, 1), (30, 3), (20, 2)] {
            let mut req = Request::new(Num { value: 0 });
            req.extensions_mut().insert(Want(want));
            assert_eq!(who_with(&c, req).await.unwrap(), id);
        }
        let err = who(&c).await.unwrap_err();
        assert_eq!(err.message(), "no tag wanted");
        stop(channel, servers).await;
    });
}

#[test]
fn an_invalid_service_config_keeps_the_last_valid_one() {
    rt::test(|| async {
        let servers = backends(2).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            Policy::default(),
        );
        let c = Client::new(channel.clone());
        // Invalid before any valid one: calls fail with why.
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {"bad": 1}}]}"#,
            )));
        let err = who(&c).await.unwrap_err();
        assert!(err.message().contains("invalid service config"), "{err:?}");
        assert!(err.message().contains("is not allowed"), "{err:?}");
        // A valid one, then an invalid one: the valid one stays.
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {}}]}"#,
            )));
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {"bad": 1}}]}"#,
            )));
        for _ in 0..5 {
            let mut req = Request::new(Num { value: 0 });
            req.extensions_mut().insert(Want(20));
            req.set_wait_for_ready(true);
            assert_eq!(who_with(&c, req).await.unwrap(), 2);
        }
        stop(channel, servers).await;
    });
}

#[test]
fn resolver_errors_keep_endpoints_and_config() {
    rt::test(|| async {
        let servers = backends(2).await;
        let feed = Feed::default();
        let channel = Channel::balance_with(template(), feed.clone(), Policy::default());
        let endpoints = servers.iter().map(|s| ResolvedEndpoint::new([s.addr]));
        feed.push(Ok(ResolverUpdate::new(endpoints)
            .with_service_config(r#"{"loadBalancingPolicy": "round_robin"}"#)));
        let c = Client::new(channel.clone());
        while spread(&c, 2).await.len() < 2 {}
        feed.push(Err(Status::unavailable("the registry is down")));
        // Still round_robin over both.
        rt::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(spread(&c, 20).await, BTreeMap::from([(1, 10), (2, 10)]));
        stop(channel, servers).await;
    });
}

#[test]
fn an_endpoint_dials_its_addresses_in_turn() {
    rt::test(|| async {
        let servers = backends(1).await;
        let dead = rt::nothing_listens();
        let feed = Feed::default();
        let channel = Channel::balance_with(template(), feed.clone(), Policy::default());
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([
            dead,
            servers[0].addr,
        ])])));
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 1);
        stop(channel, servers).await;
    });
}

#[test]
fn wrr_locality_spreads_over_localities_by_weight() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let policy = Policy::from_json(
            r#"[{"wrr_locality_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#,
        )
        .unwrap();
        let channel = Channel::balance_with(template(), feed.clone(), policy);
        let in_locality = |s: &TestServer, name: &str, weight| {
            ResolvedEndpoint::new([s.addr]).with_attribute(Locality::new(name, weight))
        };
        feed.push(Ok(ResolverUpdate::new([
            in_locality(&servers[0], "a", 1),
            in_locality(&servers[1], "b", 3),
            in_locality(&servers[2], "off", 0),
        ])));
        let c = Client::new(channel.clone());
        while spread(&c, 4).await.len() < 2 {}
        // Localities are picked at random by weight: "a" gets a quarter.
        // (400 calls tell that from an even split by 11 standard
        // deviations.)
        let counts = spread(&c, 400).await;
        assert!(!counts.contains_key(&3), "{counts:?}");
        assert_eq!(counts[&1] + counts[&2], 400, "{counts:?}");
        assert_share(counts[&1], 400, 0.25, &counts);
        stop(channel, servers).await;
    });
}

#[test]
fn ring_hash_uses_the_request_hash_extension() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let policy = Policy::from_json(r#"[{"ring_hash_experimental": {}}]"#).unwrap();
        let channel = Channel::balance_with(template(), feed.clone(), policy);
        feed.push(Ok(ResolverUpdate::new(
            servers.iter().map(|s| ResolvedEndpoint::new([s.addr])),
        )));
        let c = Client::new(channel.clone());
        let mut owners = std::collections::BTreeSet::new();
        for hash in 0..40u64 {
            let hash = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut first = None;
            for _ in 0..3 {
                let mut req = Request::new(Num { value: 0 });
                req.extensions_mut().insert(RequestHash(hash));
                let id = who_with(&c, req).await.unwrap();
                assert_eq!(*first.get_or_insert(id), id);
            }
            owners.insert(first.unwrap());
        }
        assert_eq!(owners.len(), 3);
        stop(channel, servers).await;
    });
}
