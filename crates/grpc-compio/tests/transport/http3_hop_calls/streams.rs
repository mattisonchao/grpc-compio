//! Streams across the hop over HTTP/3: server, client and bidi streaming with their trailers, and multi-MiB messages both ways.

use super::*;

#[test]
fn http3_server_streaming_crosses_the_hop_and_ends_with_its_trailers() {
    let cluster = Cluster::start(2, plain);
    rt::block_on(async {
        let c = cluster.client(0);
        let resp = c
            .server_streaming(
                keyed(msg(40), owned_by_1()),
                "/test.Shard/Count",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            hint(resp.metadata()),
            Some(1),
            "first headers name the owner"
        );
        let mut s = resp.into_inner();
        let mut n = 0;
        while let Some(m) = s.message().await.unwrap() {
            assert_eq!(m.value, n);
            assert_eq!(m.pad, pattern(100, n as u8));
            assert_from(&m.text, 1);
            n += 1;
        }
        assert_eq!(n, 40);
        assert_trailers(&s.trailers().await.unwrap().unwrap(), "count");
        assert_eq!(
            cluster.settled("/test.Shard/Count", 1).await,
            [(1, Code::Ok)]
        );
        c.inner().close();
    });
    cluster.stop();
}

#[test]
fn http3_client_streaming_crosses_the_hop_and_ends_with_its_trailers() {
    let cluster = Cluster::start(2, plain);
    rt::block_on(async {
        let c = cluster.client(0);
        let input = futures_util::stream::iter((1..=30).map(|value| Msg {
            value,
            pad: pattern(1000, value as u8),
            ..Msg::default()
        }));
        let resp = c
            .client_streaming(
                keyed(input, owned_by_1()),
                "/test.Shard/Sum",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        assert_trailers(resp.trailers().unwrap(), "sum");
        let reply = resp.into_inner();
        assert_from(&reply.text, 1);
        assert_eq!(reply.value, 30 * 31 / 2);
        assert_eq!(reply.pad, vec![1; 30], "every message arrived intact");
        assert_eq!(cluster.settled("/test.Shard/Sum", 1).await, [(1, Code::Ok)]);
        c.inner().close();
    });
    cluster.stop();
}

/// A request stream that yields message `i` only once `i` echoes have come
/// back: each message must cross the hop both ways before the next is sent,
/// so a relay that held either direction back until the end would stall.
#[test]
fn http3_bidi_streaming_crosses_the_hop_in_lockstep_and_ends_with_its_trailers() {
    let cluster = Cluster::start(2, plain);
    rt::block_on(async {
        let c = cluster.client(0);
        let echoed = Rc::new(Cell::new(0i64));
        let waiter: Rc<Cell<Option<Waker>>> = Rc::default();
        let total = 25;
        let input = {
            let (echoed, waiter) = (echoed.clone(), waiter.clone());
            futures_util::stream::unfold(0i64, move |i| {
                let (echoed, waiter) = (echoed.clone(), waiter.clone());
                async move {
                    if i == total {
                        return None;
                    }
                    std::future::poll_fn(|cx| {
                        if echoed.get() >= i {
                            Poll::Ready(())
                        } else {
                            waiter.set(Some(cx.waker().clone()));
                            Poll::Pending
                        }
                    })
                    .await;
                    Some((msg(i), i + 1))
                }
            })
        };
        let resp = c
            .streaming(
                keyed(input, owned_by_1()),
                "/test.Shard/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut echoes = resp.into_inner();
        let lockstep = async {
            while let Some(echo) = echoes.message().await.unwrap() {
                assert_eq!(echo.value, echoed.get());
                assert_from(&echo.text, 1);
                echoed.set(echoed.get() + 1);
                if let Some(w) = waiter.take() {
                    w.wake();
                }
            }
        };
        rt::timeout(Duration::from_secs(10), lockstep)
            .await
            .expect("the echoes stalled");
        assert_eq!(echoed.get(), total);
        assert_trailers(&echoes.trailers().await.unwrap().unwrap(), "echo");
        assert_eq!(
            cluster.settled("/test.Shard/Echo", 1).await,
            [(1, Code::Ok)]
        );
        c.inner().close();
    });
    cluster.stop();
}

/// Single messages of several MiB, far past the relay's 64 KiB response
/// bound and the stream windows (64 KiB here), both ways: they arrive
/// intact, and nothing deadlocks waiting for window or room.
#[test]
fn http3_multi_mib_messages_cross_the_hop_both_ways_intact() {
    fn small_windows(server: Server) -> Server {
        server
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(256 * 1024)
    }
    let cluster = Cluster::start(2, small_windows);
    rt::block_on(async {
        let c = cluster.client(0);
        let key = owned_by_1();
        let big = async {
            // 3 MiB up, 5 MiB down, in one unary call.
            let up = 3 << 20;
            let down = 5 << 20;
            let resp = c
                .unary(
                    keyed(
                        Msg {
                            value: down as i64,
                            pad: pattern(up, down as u8),
                            ..Msg::default()
                        },
                        key,
                    ),
                    "/test.Shard/Big",
                    Codec::default(),
                )
                .await
                .unwrap();
            assert_eq!(hint(resp.metadata()), Some(1));
            let reply = resp.into_inner();
            assert_from(&reply.text, 1);
            assert_eq!(reply.value, up as i64, "the owner got the whole request");
            assert_eq!(reply.pad.len(), down);
            assert!(
                reply.pad == pattern(down, up as u8),
                "the response is intact"
            );

            // Four 1 MiB messages each way on one stream, while the client
            // is still sending: both windows fill at once.
            let input = futures_util::stream::iter((0..4).map(|value| Msg {
                value,
                pad: pattern(1 << 20, value as u8),
                ..Msg::default()
            }));
            let resp = c
                .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
                .await
                .unwrap();
            let mut echoes = resp.into_inner();
            let mut n = 0;
            while let Some(echo) = echoes.message().await.unwrap() {
                assert_eq!(echo.value, n);
                assert!(echo.pad == pattern(1 << 20, n as u8), "echo {n} is intact");
                n += 1;
            }
            assert_eq!(n, 4);
            assert_trailers(&echoes.trailers().await.unwrap().unwrap(), "echo");
        };
        rt::timeout(Duration::from_secs(30), big)
            .await
            .expect("the large messages stalled across the hop");
        assert_eq!(cluster.settled("/test.Shard/Big", 1).await, [(1, Code::Ok)]);
        assert_eq!(
            cluster.settled("/test.Shard/Echo", 1).await,
            [(1, Code::Ok)]
        );
        c.inner().close();
    });
    cluster.stop();
}
