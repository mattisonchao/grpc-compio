//! The channel's connectivity state as backends and the resolver change, and responses naming their backend.

use super::*;

/// Follows `channel`'s state changes until it is `want`, failing after 10 s.
/// Returns the states seen on the way, `want` last.
async fn until_state(channel: &Channel, want: ConnectivityState) -> Vec<ConnectivityState> {
    let mut seen = vec![channel.state(false)];
    let deadline = rt::now() + Duration::from_secs(10);
    while *seen.last().unwrap() != want {
        let from = *seen.last().unwrap();
        let mut change = pin!(channel.wait_for_state_change(from));
        let mut timer = pin!(rt::sleep_until(deadline));
        let next = poll_fn(|cx| {
            if let Poll::Ready(state) = change.as_mut().poll(cx) {
                return Poll::Ready(Some(state));
            }
            timer.as_mut().poll(cx).map(|()| None)
        })
        .await;
        match next {
            Some(state) => seen.push(state),
            None => panic!("never {want}: saw {seen:?}"),
        }
    }
    seen
}

#[test]
fn connectivity_of_a_channel_to_one_endpoint() {
    use ConnectivityState::*;
    rt::test(|| async {
        // The port stays the test's between the backend's two runs.
        let port = common::HeldPort::new().await;
        let b1 = serve_on(1, port.listener().await);
        let addr = b1.addr;
        let channel = Channel::from_endpoint(endpoint(addr));
        assert_eq!(channel.state(false), Idle);
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(channel.state(false), Idle, "asking without connecting");
        assert!(!channel.is_connected());
        // Asking to connect: idle, connecting, ready.
        assert_eq!(channel.state(true), Idle);
        let seen = until_state(&channel, Ready).await;
        assert!(
            seen == [Idle, Connecting, Ready] || seen == [Idle, Ready],
            "{seen:?}"
        );
        assert!(channel.is_connected());
        // A state that already differs is returned at once.
        assert_eq!(channel.wait_for_state_change(Idle).await, Ready);
        // Losing the connection: back to idle, and nothing reconnects.
        b1.shutdown().await;
        assert_eq!(until_state(&channel, Idle).await.last(), Some(&Idle));
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(channel.state(false), Idle);
        // Nothing listens now: connecting fails.
        channel.state(true);
        let seen = until_state(&channel, TransientFailure).await;
        assert!(!seen.contains(&Ready), "{seen:?}");
        // The server comes back: the channel retries on its own after its
        // backoff, and stays failing until then.
        let b1 = serve_on(1, port.listener().await);
        let seen = until_state(&channel, Ready).await;
        assert!(!seen.contains(&Idle), "{seen:?}");
        // Close brings it back to idle at once.
        channel.close();
        assert_eq!(channel.state(false), Idle);
        b1.shutdown().await;
    });
}

#[test]
fn connectivity_of_a_round_robin_channel_adds_up_its_connections() {
    use ConnectivityState::*;
    rt::test(|| async {
        let b1 = backend(1).await;
        let dead = dead_addr(2);
        let channel = Channel::balance_list([endpoint(b1.addr), endpoint(dead.addr)]);
        channel.state(true);
        // One ready connection is enough.
        until_state(&channel, Ready).await;
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(channel.state(false), Ready, "the dead one doesn't matter");
        // Every connection down: failing.
        b1.shutdown().await;
        let seen = until_state(&channel, TransientFailure).await;
        assert!(
            !seen.contains(&Idle),
            "round_robin reconnects at once: {seen:?}"
        );
        channel.close();
    });
}

#[test]
fn connectivity_follows_the_resolver() {
    use ConnectivityState::*;
    rt::test(|| async {
        let b1 = backend(1).await;
        for policy in POLICIES {
            let resolver = ManualResolver::new();
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            assert_eq!(channel.state(false), Idle, "{policy:?}");
            channel.state(true);
            rt::sleep(Duration::from_millis(10)).await;
            assert_eq!(channel.state(false), Idle, "{policy:?}: no list yet");
            resolver.fail("no such host");
            until_state(&channel, TransientFailure).await;
            resolver.update([b1.addr]);
            until_state(&channel, Ready).await;
            // An error with a list in use changes nothing.
            resolver.fail("no such host");
            rt::sleep(Duration::from_millis(10)).await;
            assert_eq!(channel.state(false), Ready, "{policy:?}");
            // No addresses at all: failing.
            resolver.update([]);
            until_state(&channel, TransientFailure).await;
            channel.close();
        }
        b1.shutdown().await;
    });
}

#[test]
fn a_waiting_task_sees_the_change() {
    use ConnectivityState::*;
    rt::test(|| async {
        let b1 = backend(1).await;
        let channel = Channel::from_endpoint(endpoint(b1.addr));
        let watcher = {
            let channel = channel.clone();
            rt::spawn(async move { channel.wait_for_state_change(Idle).await })
        };
        rt::sleep(Duration::from_millis(50)).await;
        // A call wakes the channel; the watcher sees it leave idle.
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 1);
        let state = watcher.await.unwrap();
        assert!(matches!(state, Connecting | Ready), "{state:?}");
        channel.close();
        b1.shutdown().await;
    });
}

#[test]
fn responses_name_the_backend_that_answered() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await];
        let resolver = StaticResolver::new(backends.iter().map(|b| b.addr));
        let channel = Channel::balance_with(template(), resolver, Policy::RoundRobin);
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        for _ in 0..6 {
            let resp = c
                .unary(
                    Request::new(Num { value: 0 }),
                    "/test.Who/Who",
                    Codec::default(),
                )
                .await
                .unwrap();
            let id = resp.get_ref().value;
            assert_eq!(resp.remote_addr(), Some(backends[id as usize - 1].addr));
        }
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}
