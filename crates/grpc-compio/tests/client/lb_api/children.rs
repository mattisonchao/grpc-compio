//! Policies with children: priority failover, weighted targets, a policy swap from the resolver, and endpoint sharding.

use super::*;

fn at_path(s: &TestServer, path: &[&str]) -> ResolvedEndpoint {
    ResolvedEndpoint::new([s.addr]).with_path(path.iter().copied())
}

#[test]
fn priority_fails_over_and_back() {
    rt::test(|| async {
        let dead = dead_addr(1).await;
        let low = backend(2).await;
        let feed = Feed::default();
        let policy = Policy::from_json(
            r#"[{"priority_experimental": {
                "children": {
                    "high": {"config": [{"round_robin": {}}]},
                    "low": {"config": [{"round_robin": {}}]}
                },
                "priorities": ["high", "low"]}}]"#,
        )
        .unwrap();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new([
            ResolvedEndpoint::new([dead]).with_path(["high"]),
            at_path(&low, &["low"]),
        ])));
        let c = Client::new(channel.clone());
        // The high priority's only server is down: calls go to the low one.
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 2);
        // The high priority's server comes up: calls move back to it once
        // its subchannel reconnects.
        let high = backend_at(1, dead).await;
        let mut moved = false;
        for _ in 0..400 {
            if who(&c).await.unwrap() == 1 {
                moved = true;
                break;
            }
            rt::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(moved, "calls never went back to the high priority");
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(1, 10)]));
        stop(channel, vec![high, low]).await;
    });
}

#[test]
fn weighted_target_spreads_by_target_weight() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let policy = Policy::from_json(
            r#"[{"weighted_target_experimental": {"targets": {
                "a": {"weight": 1, "childPolicy": [{"round_robin": {}}]},
                "b": {"weight": 3, "childPolicy": [{"round_robin": {}}]}}}}]"#,
        )
        .unwrap();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new([
            at_path(&servers[0], &["a"]),
            at_path(&servers[1], &["b"]),
            at_path(&servers[2], &["b"]),
        ])));
        let c = Client::new(channel.clone());
        while spread(&c, 6).await.len() < 3 {}
        // Targets are picked at random by weight: "a" gets a quarter. With
        // 2400 calls that is 9 standard deviations from a third (calls
        // spread over endpoints instead of targets).
        let counts = spread(&c, 2400).await;
        assert_eq!(counts[&1] + counts[&2] + counts[&3], 2400, "{counts:?}");
        assert_share(counts[&1], 2400, 0.25, &counts);
        // Round robin inside "b".
        assert!(counts[&2].abs_diff(counts[&3]) <= 1, "{counts:?}");
        stop(channel, servers).await;
    });
}

#[test]
fn a_new_policy_from_the_resolver_takes_over_without_failing_calls() {
    rt::test(|| async {
        let servers = backends(2).await;
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone()).build();
        let endpoints = || servers.iter().map(|s| ResolvedEndpoint::new([s.addr]));
        feed.push(Ok(ResolverUpdate::new(endpoints()).with_service_config(
            r#"{"loadBalancingConfig": [{"pick_first": {}}]}"#,
        )));
        let c = Client::new(channel.clone());
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(1, 10)]));
        feed.push(Ok(ResolverUpdate::new(endpoints()).with_service_config(
            r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#,
        )));
        // Calls keep working while round_robin connects, then spread.
        let mut both = false;
        for _ in 0..200 {
            let counts = spread(&c, 4).await;
            assert!(!counts.contains_key(&0), "a call failed: {counts:?}");
            if counts.len() == 2 {
                both = true;
                break;
            }
        }
        assert!(both, "round_robin never took over");
        stop(channel, servers).await;
    });
}

#[test]
fn endpoint_sharding_with_lazy_pick_first_children() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let pick_first = Registry::default()
            .parse_json(r#"[{"pick_first": {}}]"#)
            .unwrap();
        let policy = Policy::from_config(Rc::new(EndpointShardingConfig::new(pick_first, true)));
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new(
            servers.iter().map(|s| ResolvedEndpoint::new([s.addr])),
        )));
        let c = Client::new(channel.clone());
        while spread(&c, 6).await.len() < 3 {}
        // A child per endpoint, taken in turn.
        assert_eq!(
            spread(&c, 30).await,
            BTreeMap::from([(1, 10), (2, 10), (3, 10)])
        );
        stop(channel, servers).await;
    });
}

// A policy with work of its own outside the channel (as RLS has): it waits
// for a lookup task to finish before it connects, and wakes the channel
// when the task is done.
