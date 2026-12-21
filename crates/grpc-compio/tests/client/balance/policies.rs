//! round_robin and pick_first against live backends: spreading, servers going and coming, resolver updates, failures, wait-for-ready and deadlines.

use super::*;

#[test]
fn round_robin_spreads_calls() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await, backend(3).await];
        let channel = Channel::balance_list(backends.iter().map(|b| endpoint(b.addr)));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2, 3]).await;
        let counts = spread(&c, 30).await;
        assert_eq!(counts, BTreeMap::from([(1, 10), (2, 10), (3, 10)]));
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}

#[test]
fn concurrent_calls_spread_too() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await];
        let channel = Channel::balance_list(backends.iter().map(|b| endpoint(b.addr)));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        let calls: Vec<_> = (0..40)
            .map(|_| {
                let c = c.clone();
                rt::spawn(async move { who(&c).await.unwrap() })
            })
            .collect();
        let mut counts = BTreeMap::<i64, usize>::new();
        for call in calls {
            *counts.entry(call.await.unwrap()).or_default() += 1;
        }
        assert_eq!(counts, BTreeMap::from([(1, 20), (2, 20)]));
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}

#[test]
fn a_server_going_down_leaves_the_rotation() {
    rt::test(|| async {
        // b2's port stays this test's once b2 is down: dials there are
        // refused, not answered by another test's server (#188).
        let port2 = common::HeldPort::new().await;
        let b2 = serve_on(2, port2.listener().await);
        let [b1, b3] = [backend(1).await, backend(3).await];
        let channel = Channel::balance_list([b1.addr, b2.addr, b3.addr].map(endpoint));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2, 3]).await;
        b2.shutdown().await;
        // Give the client a moment to see the connection end.
        rt::sleep(Duration::from_millis(200)).await;
        let counts = spread(&c, 20).await;
        // b2 is out of the rotation: every call goes to b1 or b3, about
        // half each. Not exactly half: each change of b2's state (its
        // redials are refused, then back off) gives round_robin a new
        // picker, which starts at a random index, as in gRPC C++; a change
        // within these 20 calls made it 9 and 11 under load (#188).
        assert_eq!(
            counts.keys().copied().collect::<Vec<_>>(),
            [1, 3],
            "{counts:?}"
        );
        assert!(counts.values().all(|n| *n >= 8), "{counts:?}");
        assert!(channel.is_connected());
        channel.close();
        b1.shutdown().await;
        b3.shutdown().await;
    });
}

#[test]
fn a_server_coming_back_rejoins_the_rotation() {
    rt::test(|| async {
        // b2 comes back on a port held for this test (#188).
        let port2 = common::HeldPort::new().await;
        let b2 = serve_on(2, port2.listener().await);
        let b1 = backend(1).await;
        let addr2 = b2.addr;
        let channel = Channel::balance_list([b1.addr, addr2].map(endpoint));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        b2.shutdown().await;
        rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(spread(&c, 4).await, BTreeMap::from([(1, 4)]));
        // Back on the same address: reconnected after its backoff.
        let b2 = serve_on(2, port2.listener().await);
        rt::sleep(Duration::from_secs(4)).await;
        assert_eq!(spread(&c, 4).await, BTreeMap::from([(1, 2), (2, 2)]));
        channel.close();
        b1.shutdown().await;
        b2.shutdown().await;
    });
}

#[test]
fn pick_first_uses_one_server_and_fails_over() {
    rt::test(|| async {
        let dead = dead_addr(9);
        let [b1, b2] = [backend(1).await, backend(2).await];
        let resolver = StaticResolver::new([dead.addr, b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver, Policy::PickFirst);
        let c = Client::new(channel.clone());
        // The first address is down: every call goes to the second.
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(1, 10)]));
        b1.shutdown().await;
        rt::sleep(Duration::from_millis(200)).await;
        // Then to the third.
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(2, 10)]));
        channel.close();
        b2.shutdown().await;
    });
}

#[test]
fn pick_first_is_the_default_policy() {
    assert!(matches!(Policy::default(), Policy::PickFirst));
}

#[test]
fn resolver_updates_add_and_remove_backends() {
    rt::test(|| async {
        let [b1, b2, b3] = [backend(1).await, backend(2).await, backend(3).await];
        let resolver = ManualResolver::new();
        resolver.update(vec![b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::RoundRobin);
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        // Adds the third, removes the first.
        resolver.update(vec![b2.addr, b3.addr]);
        until_all_answer(&c, &[2, 3]).await;
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(2, 5), (3, 5)]));
        // Removing every address fails calls.
        resolver.update(vec![]);
        rt::sleep(Duration::from_millis(10)).await;
        assert_eq!(who(&c).await.unwrap_err().code(), Code::Unavailable);
        resolver.update(vec![b1.addr]);
        until_all_answer(&c, &[1]).await;
        channel.close();
        for b in [b1, b2, b3] {
            b.shutdown().await;
        }
    });
}

#[test]
fn a_failed_connection_asks_the_resolver_again() {
    rt::test(|| async {
        let b1 = backend(1).await;
        let resolver = ManualResolver::new();
        resolver.update(vec![b1.addr]);
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::RoundRobin);
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 1);
        assert_eq!(resolver.resolve_now_count(), 0);
        b1.shutdown().await;
        rt::sleep(Duration::from_millis(200)).await;
        assert!(resolver.resolve_now_count() > 0);
        channel.close();
    });
}

#[test]
fn all_addresses_down_is_unavailable() {
    rt::test(|| async {
        for policy in [Policy::RoundRobin, Policy::PickFirst] {
            let dead = [dead_addr(1), dead_addr(2)];
            let addrs = [dead[0].addr, dead[1].addr];
            let channel =
                Channel::balance_with(template(), StaticResolver::new(addrs), policy.clone());
            let c = Client::new(channel.clone());
            let err = who(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{policy:?}: {err:?}");
            // Still failing fast while backing off.
            let err = who(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{policy:?}: {err:?}");
            assert!(channel.ready().await.is_err());
            assert!(!channel.is_connected());
        }
    });
}

#[test]
fn all_addresses_down_with_wait_for_ready_is_deadline_exceeded() {
    rt::test(|| async {
        for policy in [Policy::RoundRobin, Policy::PickFirst] {
            let dead = [dead_addr(1), dead_addr(2)];
            let addrs = [dead[0].addr, dead[1].addr];
            let channel =
                Channel::balance_with(template(), StaticResolver::new(addrs), policy.clone());
            let c = Client::new(channel.clone());
            let mut req = Request::new(Num { value: 0 });
            req.set_wait_for_ready(true);
            req.set_timeout(Duration::from_millis(300));
            let start = rt::now();
            let err = who_with(&c, req).await.unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded, "{policy:?}: {err:?}");
            assert!(rt::now() - start < Duration::from_secs(5));
        }
    });
}

#[test]
fn wait_for_ready_reaches_a_server_that_starts_later() {
    rt::test(|| async {
        // Nothing listens until the server starts there, on a port held
        // for this test all along (#188).
        let port = common::HeldPort::new().await;
        let addr = port.addr;
        let channel = Channel::balance_list([endpoint(addr)]);
        let c = Client::new(channel.clone());
        let starter = rt::spawn(async move {
            rt::sleep(Duration::from_millis(200)).await;
            serve_on(1, port.listener().await)
        });
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        req.set_timeout(Duration::from_secs(30));
        assert_eq!(who_with(&c, req).await.unwrap(), 1);
        channel.close();
        starter.await.unwrap().shutdown().await;
    });
}

#[test]
fn calls_wait_for_the_first_resolution() {
    rt::test(|| async {
        let b1 = backend(1).await;
        let resolver = ManualResolver::new();
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::PickFirst);
        let c = Client::new(channel.clone());
        let call = rt::spawn(async move { who(&c).await });
        rt::sleep(Duration::from_millis(100)).await;
        resolver.update(vec![b1.addr]);
        assert_eq!(call.await.unwrap().unwrap(), 1);
        channel.close();
        b1.shutdown().await;
    });
}

#[test]
fn the_template_deadline_applies() {
    rt::test(|| async {
        let resolver = ManualResolver::new();
        let template = template().timeout(Duration::from_millis(100));
        let channel = Channel::balance_with(template, resolver, Policy::RoundRobin);
        let c = Client::new(channel);
        // No address ever comes: the default deadline ends the wait.
        let err = who(&c).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
    });
}

#[test]
fn an_empty_list_is_unavailable() {
    rt::test(|| async {
        let c = Client::new(Channel::balance_list([]));
        assert_eq!(who(&c).await.unwrap_err().code(), Code::Unavailable);
    });
}
