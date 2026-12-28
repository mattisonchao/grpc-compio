//! Where calls run, and the hop to their owner: rejected calls, the hint, deadlines, cancellation, streams and graceful shutdowns across the hop.

use super::*;

#[test]
fn the_default_router_keeps_calls_where_they_arrive() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::start(n, Routing::None, plain).await;
        for slot in 0..n {
            let c = cluster.client(slot);
            for key in [None, Some(0), Some(1), Some(2)] {
                let (text, hinted) = where_is(&c, key).await.unwrap();
                assert_from(&text, slot);
                assert_eq!(hinted, None, "no hint without route_by");
            }
            c.inner().close();
        }
        let ended = cluster.settled("/test.Shard/Where", 4 * n as usize).await;
        for slot in 0..n {
            assert_eq!(ended.iter().filter(|(c, _)| *c == slot).count(), 4);
        }
        cluster.stop().await;
    });
}

#[test]
fn a_rejected_call_is_answered_where_it_arrives_and_never_runs() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let h2 = connect(cluster.addrs[1]).await;
        let mut send = h2.clone();
        let answer = common::call(
            &mut send,
            request("/test.Shard/Where", &[("shard-id", "not-a-number")]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(answer.code(), Code::InvalidArgument);
        assert_eq!(answer.status().message(), "bad shard-id");
        // Trailers-Only, with no owner named.
        assert!(answer.trailers.is_none());
        assert!(answer.headers.get("compio-owner-slot").is_none());
        // A good call still runs, so its end is the only one observed.
        let key = HashPlacement::new(2).key_on(1).to_string();
        let answer = common::call(
            &mut send,
            request("/test.Shard/Where", &[("shard-id", &key)]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(
            cluster.settled("/test.Shard/Where", 1).await,
            [(1, Code::Ok)]
        );
        rt::sleep(Duration::from_millis(20)).await;
        assert_eq!(cluster.ended("/test.Shard/Where").len(), 1);
        drop(h2);
        cluster.stop().await;
    });
}

#[test]
fn owned_call_runs_where_it_arrives_and_names_its_slot() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for slot in 0..n {
            let c = cluster.client(slot);
            let (text, hinted) = where_is(&c, Some(placement.key_on(slot))).await.unwrap();
            assert_from(&text, slot);
            // Ran where it arrived, and still names its owner, so a client
            // learns it.
            assert_eq!(hinted, Some(slot));
            // No key: runs where it arrived, and names no owner.
            let (text, hinted) = where_is(&c, None).await.unwrap();
            assert_from(&text, slot);
            assert_eq!(hinted, None);
            c.inner().close();
        }
        let ended = cluster.settled("/test.Shard/Where", 2 * n as usize).await;
        for slot in 0..n {
            let on_slot = ended.iter().filter(|(c, _)| *c == slot).count();
            assert_eq!(on_slot, 2, "{ended:?}");
        }
        cluster.stop().await;
    });
}

#[test]
fn call_on_the_wrong_slot_hops_to_its_owner() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let c = cluster.client(accepting);
            for owner in 0..n {
                let (text, hinted) = where_is(&c, Some(placement.key_on(owner))).await.unwrap();
                assert_from(&text, owner);
                assert_eq!(hinted, Some(owner));
            }
            c.inner().close();
        }
        // Each call was observed once, on its owner slot.
        let ended = cluster.settled("/test.Shard/Where", (n * n) as usize).await;
        assert_eq!(ended.len(), (n * n) as usize);
        for slot in 0..n {
            let on_slot: Vec<_> = ended.iter().filter(|(c, _)| *c == slot).collect();
            assert_eq!(on_slot.len(), n as usize, "{ended:?}");
            assert!(on_slot.iter().all(|(_, code)| *code == Code::Ok));
        }
        cluster.stop().await;
    });
}

/// The hint goes in the first header block only: the response headers, or
/// the Trailers-Only block of a call that fails at once. Never in trailers.
#[test]
fn the_hint_is_in_the_first_header_block_only() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1).to_string();
        let h2 = connect(cluster.addrs[0]).await;
        let mut send = h2.clone();
        let ok = common::call(
            &mut send,
            request("/test.Shard/Where", &[("shard-id", &key)]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(ok.code(), Code::Ok);
        assert_eq!(ok.headers.get("compio-owner-slot").unwrap(), "1");
        let trailers = ok.trailers.as_ref().expect("trailers after the headers");
        assert!(trailers.get("compio-owner-slot").is_none());

        let failed = common::call(
            &mut send,
            request("/test.Shard/Fail", &[("shard-id", &key)]),
            framed_msg(&msg(0)),
        )
        .await;
        assert_eq!(failed.code(), Code::NotFound);
        assert!(failed.trailers.is_none(), "a Trailers-Only response");
        assert_eq!(failed.headers.get("compio-owner-slot").unwrap(), "1");
        assert!(failed.status().message().starts_with("1/"));
        drop(h2);

        // The client sees it in the failed call's metadata too.
        let c = cluster.client(0);
        let err = c
            .unary(keyed(msg(0), 1), "/test.Shard/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let owner = HashPlacement::new(2).owner(1).get();
        assert_eq!(hint(err.metadata()), Some(owner));
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn deadline_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);
        // Connect first: the deadline is about the call across the hop, and
        // a dial that outlasts it under load would end the call before the
        // server saw it.
        c.inner().ready().await.unwrap();
        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_millis(100));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_secs(5));
        let ended = cluster.settled("/test.Shard/Sleep", 1).await;
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].0, 1, "ended on the owner slot");
        assert!(
            matches!(ended[0].1, Code::DeadlineExceeded | Code::Cancelled),
            "{ended:?}"
        );
        // The server's own cap on deadlines applies across the hop too.
        c.inner().close();
        cluster.stop().await;

        fn capped(server: Server) -> Server {
            server.timeout(Duration::from_millis(50))
        }
        let cluster = Cluster::hashed(2, capped).await;
        let c = cluster.client(0);
        let err = c
            .unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(
            cluster.settled("/test.Shard/Sleep", 1).await,
            [(1, Code::DeadlineExceeded)]
        );
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn cancellation_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);
        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        // A stream names its owner with its first headers.
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut ticks = resp.into_inner();
        for i in 0..3 {
            let tick = ticks.message().await.unwrap().unwrap();
            assert_eq!(tick.value, i);
            assert_from(&tick.text, 1);
        }
        drop(ticks);
        assert_eq!(
            cluster.settled("/test.Shard/Ticks", 1).await,
            [(1, Code::Cancelled)]
        );
        // The connection carries on.
        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn streaming_across_the_hop() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);

        let input = futures_util::stream::iter((1..=20).map(msg));
        let reply = c
            .client_streaming(keyed(input, key), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint(reply.metadata()), Some(1));
        let reply = reply.into_inner();
        assert_eq!(reply.value, 210);
        assert_from(&reply.text, 1);

        let input = futures_util::stream::iter((0..50).map(msg));
        let echoes = c
            .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint(echoes.metadata()), Some(1));
        let mut echoes = echoes.into_inner();
        let mut n = 0;
        while let Some(echo) = echoes.message().await.unwrap() {
            assert_eq!(echo.value, n);
            assert_from(&echo.text, 1);
            n += 1;
        }
        assert_eq!(n, 50);

        let ended = cluster.settled("/test.Shard/Echo", 1).await;
        assert_eq!(ended, [(1, Code::Ok)]);
        assert_eq!(cluster.ended("/test.Shard/Sum"), [(1, Code::Ok)]);
        c.inner().close();
        cluster.stop().await;
    });
}

/// A graceful shutdown waits for the calls handed to other slots: two
/// streams handed from slot 0 to slot 1 run on through it, one to its
/// end, and the slots end once the client lets the other go.
#[test]
fn a_graceful_shutdown_waits_for_handed_calls() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);
        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        let mut ticks = resp.into_inner();
        assert_eq!(ticks.message().await.unwrap().unwrap().value, 0);
        let (send, input) = futures_channel::mpsc::unbounded();
        send.unbounded_send(msg(1)).unwrap();
        let mut echoes = c
            .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(echoes.message().await.unwrap().unwrap().value, 1);
        // Both run on slot 1 as the shutdown starts.
        cluster.shut_down();
        for i in 1..4 {
            let tick = ticks.message().await.unwrap().unwrap();
            assert_eq!(tick.value, i);
            assert_from(&tick.text, 1);
        }
        send.unbounded_send(msg(2)).unwrap();
        drop(send);
        let echo = echoes.message().await.unwrap().unwrap();
        assert_eq!(echo.value, 2);
        assert_from(&echo.text, 1);
        assert!(echoes.message().await.unwrap().is_none());
        assert_eq!(
            cluster.settled("/test.Shard/Echo", 1).await,
            [(1, Code::Ok)]
        );
        drop(ticks);
        assert_eq!(
            cluster.settled("/test.Shard/Ticks", 1).await,
            [(1, Code::Cancelled)]
        );
        rt::timeout(Duration::from_secs(10), cluster.stop())
            .await
            .expect("the slots end once their handed calls have");
    });
}
