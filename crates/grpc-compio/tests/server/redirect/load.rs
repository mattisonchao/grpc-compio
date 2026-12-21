//! Hops under load: flow control, many concurrent calls, and missed keys resolved once per core.

use super::*;

#[test]
fn flow_control_across_the_hop() {
    // The owner core gives window back only as its handler reads, as for a
    // local call: a handler that doesn't read holds about one stream window,
    // and the rest arrives once it does.
    const WINDOW: u32 = 64 * 1024;
    fn small_window(server: Server) -> Server {
        server
            .initial_stream_window_size(WINDOW)
            .initial_connection_window_size(16 * WINDOW)
    }
    rt::test(|| async {
        let cluster = Cluster::hashed(2, small_window).await;
        let key = HashPlacement::new(2).key_on(1).to_string();
        let h2 = connect(cluster.addrs[0]).await;
        let mut send = h2.clone().ready().await.unwrap();
        let (response, mut tx) = send
            .send_request(request("/test.Shard/Hold", &[("shard-id", &key)]), false)
            .unwrap();
        let messages = 256;
        let pusher = rt::spawn(async move {
            for i in 0..messages {
                let m = framed_msg(&Msg {
                    value: i,
                    pad: vec![7; 4096],
                    ..Msg::default()
                });
                tx.reserve_capacity(m.len());
                std::future::poll_fn(|cx| tx.poll_capacity(cx)).await;
                tx.send_data(m, false).unwrap();
            }
            tx.send_data(Bytes::new(), true).unwrap();
        });
        let answer = read_answer(response).await;
        pusher.await.unwrap();
        assert_eq!(answer.code(), Code::Ok);
        let reply = &answer.decoded::<Msg>()[0];
        assert_eq!(reply.value, messages);
        let (core, buffered) = reply.text.split_once('/').unwrap();
        assert_eq!(core, "1");
        let buffered: usize = buffered.parse().unwrap();
        assert!(
            buffered <= WINDOW as usize + 16 * 1024,
            "buffered {buffered} bytes while the handler didn't read"
        );
        drop(h2);
        cluster.stop().await;
    });
}

#[test]
fn many_concurrent_calls_spread_over_cores() {
    rt::test(|| async {
        let n = 4;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let clients: Vec<_> = (0..n).map(|core| cluster.client(core)).collect();
        let calls = 200u64;
        let replies = futures_util::future::join_all((0..calls).map(|key| {
            let c = &clients[(key % n as u64) as usize];
            async move {
                let req = keyed(msg(key as i64), key);
                let reply = c
                    .unary(req, "/test.Shard/Where", Codec::default())
                    .await
                    .unwrap()
                    .into_inner();
                (key, reply)
            }
        }))
        .await;
        let mut per_core: HashMap<u32, usize> = HashMap::new();
        for (key, reply) in replies {
            assert_eq!(reply.value, key as i64);
            let owner = placement.owner(key).get();
            assert_from(&reply.text, owner);
            *per_core.entry(owner).or_default() += 1;
        }
        let ended = cluster.settled("/test.Shard/Where", calls as usize).await;
        for core in 0..n {
            let seen = ended.iter().filter(|(c, _)| *c == core).count();
            assert_eq!(seen, per_core.get(&core).copied().unwrap_or(0));
        }
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}

/// A table placement misses on a key a core hasn't seen, resolves it
/// (asynchronously) once on that core, and finds it with `lookup` after.
#[test]
fn a_missed_key_is_resolved_once_per_core() {
    rt::test(|| async {
        let n = 3;
        let table = Table::new(n);
        let cluster = Cluster::start(n, Routing::Table(table.clone()), plain).await;
        let clients: Vec<_> = (0..n).map(|core| cluster.client(core)).collect();
        // Many calls for a few keys at once: every core accepts calls for
        // every key.
        let keys = 6u64;
        let calls = futures_util::future::join_all((0..keys * u64::from(n) * 3).map(|i| {
            let c = &clients[((i / keys) % u64::from(n)) as usize];
            async move { (i % keys, where_is(c, Some(i % keys)).await.unwrap()) }
        }))
        .await;
        // Least loaded: 6 keys on 3 cores, 2 each.
        let mut owners = HashMap::new();
        for key in 0..keys {
            owners.insert(key, table.place(RouteKey::from(key)).get());
        }
        for core in 0..n {
            assert_eq!(owners.values().filter(|c| **c == core).count(), 2);
        }
        for (key, (text, hinted)) in calls {
            assert_from(&text, owners[&key]);
            assert_eq!(hinted, Some(owners[&key]));
        }
        // Each core resolved each key once, however many calls for it it
        // accepted at once, and whether it missed as the accepting core or
        // as the owner a call was handed to.
        for core in 0..n {
            for key in 0..keys {
                let resolves = table.resolves(core, key);
                assert_eq!(
                    resolves, 1,
                    "core {core} resolved key {key} {resolves} times"
                );
            }
        }
        // Known everywhere now: more calls resolve nothing.
        let before = table.total_resolves();
        for c in &clients {
            for key in 0..keys {
                assert_from(&where_is(c, Some(key)).await.unwrap().0, owners[&key]);
            }
        }
        assert_eq!(table.total_resolves(), before);
        for c in clients {
            c.inner().close();
        }
        cluster.stop().await;
    });
}
