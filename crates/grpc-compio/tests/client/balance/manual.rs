//! A manual resolver's errors and updates, under each policy.

use super::*;

#[test]
fn manual_resolver_errors_before_a_list_fail_calls_until_one_comes() {
    rt::test(|| async {
        let b1 = backend(1).await;
        for policy in POLICIES {
            let resolver = ManualResolver::new();
            resolver.fail("no such host");
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            let c = Client::new(channel.clone());
            let err = who(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{policy:?}: {err:?}");
            assert!(
                err.message().contains("no such host"),
                "{policy:?}: {err:?}"
            );
            // A later error replaces the reported one.
            resolver.fail("still no such host");
            rt::sleep(Duration::from_millis(10)).await;
            let err = who(&c).await.unwrap_err();
            assert!(
                err.message().contains("still no such host"),
                "{policy:?}: {err:?}"
            );
            // Recovery: the first list is used.
            resolver.update([b1.addr]);
            until_all_answer(&c, &[1]).await;
            channel.close();
        }
        b1.shutdown().await;
    });
}

#[test]
fn manual_resolver_errors_keep_the_current_list() {
    rt::test(|| async {
        let b1 = backend(1).await;
        for policy in POLICIES {
            let resolver = ManualResolver::new();
            resolver.update([b1.addr]);
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            let c = Client::new(channel.clone());
            assert_eq!(who(&c).await.unwrap(), 1, "{policy:?}");
            resolver.fail("the registry is down");
            rt::sleep(Duration::from_millis(10)).await;
            for _ in 0..5 {
                assert_eq!(who(&c).await.unwrap(), 1, "{policy:?}");
            }
            channel.close();
        }
        b1.shutdown().await;
    });
}

#[test]
fn manual_resolver_updates_move_pick_first() {
    rt::test(|| async {
        let [b1, b2] = [backend(1).await, backend(2).await];
        let resolver = ManualResolver::new();
        resolver.update([b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::PickFirst);
        let c = Client::new(channel.clone());
        assert_eq!(spread(&c, 5).await, BTreeMap::from([(1, 5)]));
        // A list that keeps the connection in use keeps using it.
        resolver.update([b2.addr, b1.addr]);
        rt::sleep(Duration::from_millis(10)).await;
        assert_eq!(spread(&c, 5).await, BTreeMap::from([(1, 5)]));
        // A list without it starts over on the new list.
        resolver.update([b2.addr]);
        until_all_answer(&c, &[2]).await;
        // No addresses: calls fail, until a list comes again.
        resolver.update([]);
        rt::sleep(Duration::from_millis(10)).await;
        assert_eq!(who(&c).await.unwrap_err().code(), Code::Unavailable);
        resolver.update([b1.addr]);
        until_all_answer(&c, &[1]).await;
        channel.close();
        for b in [b1, b2] {
            b.shutdown().await;
        }
    });
}

#[test]
fn manual_resolver_is_asked_again_after_a_lost_connection() {
    rt::test(|| async {
        for policy in POLICIES {
            // b1 comes back on a port held for this test (#188).
            let port = common::HeldPort::new().await;
            let b1 = serve_on(1, port.listener().await);
            let resolver = ManualResolver::new();
            resolver.update([b1.addr]);
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            let c = Client::new(channel.clone());
            assert_eq!(who(&c).await.unwrap(), 1, "{policy:?}");
            assert_eq!(resolver.resolve_now_count(), 0, "{policy:?}");
            b1.shutdown().await;
            rt::sleep(Duration::from_millis(200)).await;
            assert!(resolver.resolve_now_count() > 0, "{policy:?}");
            // The server comes back at the same address: calls recover.
            let b1 = serve_on(1, port.listener().await);
            until_all_answer(&c, &[1]).await;
            channel.close();
            b1.shutdown().await;
        }
    });
}
