//! Placement changes: stale owners, moving placements, owners not serving, a second server on a core, and core-aware channels.

use super::*;

#[test]
fn stale_owner_bounces_the_call_back() {
    rt::test(|| async {
        // Core 0 still thinks core 1 owns key 7, which moved to core 2.
        let stale = Arc::new(Stale {
            owners: Mutex::new(HashMap::from([(RouteKey::from(7), CoreId::new(2))])),
            stale: CoreId::new(0),
            wrong: CoreId::new(1),
            lag: AtomicU32::new(1),
        });
        let cluster = Cluster::start(3, Routing::Views(stale.clone()), plain).await;
        let c = cluster.client(0);
        let (text, hinted) = where_is(&c, Some(7)).await.unwrap();
        assert_from(&text, 2);
        assert_eq!(hinted, Some(2), "names the core that really owns it");
        assert_eq!(stale.lag.load(Ordering::SeqCst), 0);
        // Core 1 gave it back without running it.
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(2, Code::Ok)]
        );

        // Stale for longer than the hand-offs allow: the call fails, unrun.
        stale.lag.store(100, Ordering::SeqCst);
        let err = where_is(&c, Some(7)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(hint(err.metadata()).is_none());
        // The first hand-off and four more lookups on core 0 after bounces.
        assert_eq!(stale.lag.load(Ordering::SeqCst), 100 - 5);
        assert_eq!(cluster.ended("/test.Shard/Where").len(), 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn moving_placement_under_load() {
    rt::test(|| async {
        // Keys move between cores 1..n, never to core 0, so no call may run
        // on core 0, which accepts half of them.
        let n = 4;
        let keys = 8u64;
        let stale = Arc::new(Stale {
            owners: Mutex::new(
                (0..keys)
                    .map(|k| (RouteKey::from(k), CoreId::new(1)))
                    .collect(),
            ),
            stale: CoreId::new(n),
            wrong: CoreId::new(0),
            lag: AtomicU32::new(0),
        });
        let cluster = Cluster::start(n, Routing::Views(stale.clone()), plain).await;
        let moving = Arc::new(AtomicBool::new(true));
        let mover = {
            let (stale, moving) = (stale.clone(), moving.clone());
            rt::spawn(async move {
                let mut step = 0u64;
                while moving.load(Ordering::SeqCst) {
                    let key = step % keys;
                    let to = CoreId::new(1 + ((step / keys + key) % (n as u64 - 1)) as u32);
                    stale.owners.lock().unwrap().insert(RouteKey::from(key), to);
                    step += 1;
                    rt::sleep(Duration::from_micros(300)).await;
                }
            })
        };
        let clients: Vec<_> = (0..n).map(|core| cluster.client(core)).collect();
        let calls = 120u64;
        let codes = futures_util::future::join_all((0..calls).map(|i| {
            let c = &clients[if i % 2 == 0 {
                0
            } else {
                (i % n as u64) as usize
            }];
            async move {
                match where_is(c, Some(i % keys)).await {
                    Ok(_) => Code::Ok,
                    Err(status) => status.code(),
                }
            }
        }))
        .await;
        moving.store(false, Ordering::SeqCst);
        mover.await.unwrap();
        // Every call ran on a core that owned its key when it arrived there,
        // or gave up after a few bounces.
        let ok = codes.iter().filter(|c| **c == Code::Ok).count();
        assert!(
            codes
                .iter()
                .all(|c| matches!(c, Code::Ok | Code::Unavailable)),
            "{codes:?}"
        );
        assert!(ok > calls as usize / 2, "only {ok} of {calls} calls ran");
        assert_eq!(cluster.ended("/test.Shard/Where").len(), ok);
        assert!(
            cluster
                .ended("/test.Shard/Where")
                .iter()
                .all(|(core, _)| *core != 0),
            "a call ran on core 0, which owns no key"
        );
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

#[test]
fn owner_not_serving_fails_with_unavailable() {
    rt::test(|| async {
        let mut cluster = Cluster::hashed(2, plain).await;
        cluster.stop_core(1).await;
        let c = cluster.client(0);
        let placement = HashPlacement::new(2);
        let err = where_is(&c, Some(placement.key_on(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // Calls core 0 owns still run.
        let key = placement.key_on(0);
        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 0);
        c.inner().close();
        cluster.stop().await;
    });
}

/// A second server given a core that already has one fails with
/// `Error::Config`, and the core's own server keeps taking its hand-offs:
/// the second never replaced it as the core's receiver.
#[test]
fn a_second_server_on_a_served_core_fails_and_the_first_keeps_its_hops() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        // Bounded: a second server that does claim the core serves until
        // dropped, and the test would hang instead of failing (#196).
        let second = rt::timeout(
            Duration::from_secs(10),
            Server::builder()
                .core(&cluster.cores[1])
                .route_by(placement, shard_router)
                .add_service(Shard { core: 1 })
                .serve("127.0.0.1:0".parse().unwrap()),
        )
        .await
        .expect("the second server claimed core 1 and served");
        match second {
            Err(grpc_compio::transport::Error::Config(message)) => {
                assert!(message.contains("core 1"), "{message}")
            }
            other => panic!("expected Error::Config, got {other:?}"),
        }
        // Calls core 1 owns, accepted on core 0, still hop to the first
        // server, on core 1's own thread or core.
        let c = cluster.client(0);
        for _ in 0..3 {
            let (text, hinted) = where_is(&c, Some(placement.key_on(1))).await.unwrap();
            assert_from(&text, 1);
            assert_eq!(hinted, Some(1));
        }
        c.inner().close();
        cluster.stop().await;
    });
}

/// A `CoreAwareChannel` running the server's router learns each key's owner
/// from the hints, whichever core its connection reached.
#[test]
fn a_core_aware_channel_learns_the_owner_cores() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let endpoint = Endpoint::from_shared(format!("http://{}", cluster.addrs[0])).unwrap();
        let channel = CoreAwareChannel::new(endpoint).route_by(shard_router);
        let c = Client::new(channel.clone());
        for key in 0..12u64 {
            assert_eq!(channel.cached_core(RouteKey::from(key)), None);
            let reply = c
                .unary(keyed(msg(0), key), "/test.Shard/Where", Codec::default())
                .await
                .unwrap();
            assert_from(&reply.into_inner().text, placement.owner(key).get());
            assert_eq!(
                channel.cached_core(RouteKey::from(key)),
                Some(placement.owner(key))
            );
        }
        drop(c);
        channel.shutdown();
        cluster.stop().await;
    });
}
