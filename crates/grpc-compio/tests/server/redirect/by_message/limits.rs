//! A message read for the router meets the limits its handler would: the
//! stream window, the service's size limit and encodings, the framing.

use grpc_compio::server::RequestSettings;

use super::*;

/// The largest message `Packed` takes.
const PACKED_LIMIT: usize = 1024;

/// A service with a size limit and gzip, which it tells the server.
struct Packed {
    slot: u32,
}

impl NamedService for Packed {
    const NAME: &'static str = "test.Packed";
}

impl Service for Packed {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        let grpc = Grpc::new(Codec::default()).max_decoding_message_size(PACKED_LIMIT);
        #[cfg(feature = "gzip")]
        let grpc = grpc.accept_compressed(grpc_compio::codec::CompressionEncoding::Gzip);
        let mut grpc = grpc;
        grpc.unary(call, move |req: Request<Msg>| async move {
            Ok(Response::new(Msg {
                text: who(slot),
                ..req.into_inner()
            }))
        })
        .await
    }

    fn request_settings(&self) -> RequestSettings {
        let settings = RequestSettings::new().max_decoding_message_size(PACKED_LIMIT);
        #[cfg(feature = "gzip")]
        let settings = settings.accept_compressed(grpc_compio::codec::CompressionEncoding::Gzip);
        settings
    }
}

/// `n` slots routing by message, serving `Packed` next to `Shard`.
async fn with_packed(n: u32, configure: fn(Server) -> Server) -> Cluster {
    let routing = Routing::Custom(Arc::new(|slot: &SlotContext, server: Server| {
        server
            .route_by(HashPlacement::new(slot.count()), by_message)
            .add_service(Packed {
                slot: slot.id().get(),
            })
            .add_service(shard(slot))
    }));
    Cluster::start(n, routing, configure).await
}

/// A message for `key` whose encoding is `len` bytes long (at least 16).
fn sized(key: u64, len: usize) -> Msg {
    let mut m = msg(key as i64);
    let bare = m.encoded_len();
    m.pad = vec![7; len - bare - 4];
    // The pad's length prefix takes one to four bytes.
    while m.encoded_len() < len {
        m.pad.push(7);
    }
    while m.encoded_len() > len {
        m.pad.pop();
    }
    assert_eq!(m.encoded_len(), len);
    m
}

fn small_window(server: Server) -> Server {
    server.initial_stream_window_size(64 * 1024)
}

#[test]
fn a_message_larger_than_the_stream_window_arrives_whole() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, small_window).await;
        let key = HashPlacement::new(n).key_on(1);
        let c = cluster.client(0);
        for len in [60 * 1024, 64 * 1024, 200 * 1024, 1024 * 1024] {
            let big = sized(key, len);
            // `Echo` sends each message back as it came.
            let input = futures_util::stream::iter([big.clone()]);
            let echoed: Vec<Msg> = c
                .streaming(Request::new(input), "/test.Shard/Echo", Codec::default())
                .await
                .unwrap()
                .into_inner()
                .map(Result::unwrap)
                .collect()
                .await;
            assert_eq!(echoed.len(), 1);
            assert_from(&echoed[0].text, 1);
            assert!(echoed[0].pad == big.pad, "{len} bytes arrived whole");
        }
        // A stream of large messages after the first keeps flowing.
        let input = futures_util::stream::iter((0..8).map(move |i| {
            let mut m = sized(key, 100 * 1024);
            m.value = if i == 0 { key as i64 } else { 1 };
            m
        }));
        let sum = c
            .client_streaming(Request::new(input), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_from(&sum.text, 1);
        assert_eq!(sum.value, key as i64 + 7);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn the_services_size_limit_applies_with_the_handlers_status() {
    rt::test(|| async {
        let n = 2;
        let cluster = with_packed(n, plain).await;
        let key = HashPlacement::new(n).key_on(1);
        let c = cluster.client(0);
        let call = |m: Msg| c.unary(Request::new(m), "/test.Packed/Where", Codec::default());
        // At the limit: read, routed and handled.
        let reply = call(sized(key, PACKED_LIMIT)).await.unwrap().into_inner();
        assert_from(&reply.text, 1);
        // Over it: the status the handler gives, and the handler never ran.
        let over = call(sized(key, PACKED_LIMIT + 1)).await.unwrap_err();
        assert_eq!(over.code(), Code::ResourceExhausted);
        // The accepting slot answered it; the owner never saw it.
        let ended = cluster.settled("/test.Packed/Where", 2).await;
        assert_eq!(ended, [(1, Code::Ok), (0, Code::ResourceExhausted)]);
        c.inner().close();
        cluster.stop().await;

        // The same call with its key in a header fails the same way, in its
        // handler.
        let cluster = with_packed(n, plain).await;
        let c = cluster.client(0);
        let in_handler = c
            .unary(
                keyed(sized(key, PACKED_LIMIT + 1), key),
                "/test.Packed/Where",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(in_handler.code(), over.code());
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn a_hand_written_service_reads_with_the_grpc_defaults() {
    rt::test(|| async {
        // `Shard` keeps `request_settings`' default, as `Grpc::new`: 4 MiB.
        let n = 2;
        let cluster = cluster(n, plain).await;
        let key = HashPlacement::new(n).key_on(1);
        let c = cluster.client(0);
        let limit = 4 * 1024 * 1024;
        let reply = c
            .unary(
                Request::new(sized(key, limit)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        let over = c
            .unary(
                Request::new(sized(key, limit + 1)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(over.code(), Code::ResourceExhausted);
        c.inner().close();
        cluster.stop().await;
    });
}

#[cfg(feature = "gzip")]
#[test]
fn a_compressed_message_is_read_with_the_services_encodings() {
    use grpc_compio::codec::CompressionEncoding;

    rt::test(|| async {
        let n = 2;
        let cluster = with_packed(n, plain).await;
        let key = HashPlacement::new(n).key_on(1);
        let endpoint = Endpoint::from_shared(format!("http://{}", cluster.addrs[0])).unwrap();
        let c = Client::new(endpoint.connect_lazy()).send_compressed(CompressionEncoding::Gzip);
        // `Packed` takes gzip: read, decompressed for the router, routed.
        let reply = c
            .unary(
                Request::new(sized(key, 512)),
                "/test.Packed/Where",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_from(&reply.text, 1);
        assert_eq!(reply.value, key as i64);
        // `Shard` doesn't: `Unimplemented`, before anything is read.
        let refused = c
            .unary(
                Request::new(msg(key as i64)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::Unimplemented);
        assert!(
            cluster
                .ended("/test.Shard/Where")
                .iter()
                .all(|&(slot, _)| slot == 0)
        );
        c.inner().close();
        cluster.stop().await;
    });
}

fn small_budget(server: Server) -> Server {
    server.load_shed(grpc_compio::server::LoadShed::new().max_buffered_bytes(64 * 1024))
}

#[test]
fn a_message_past_the_memory_budget_fails_as_in_the_handler() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, small_budget).await;
        let key = HashPlacement::new(n).key_on(1);
        let c = cluster.client(0);
        // Within the budget: read, routed, handled.
        let reply = c
            .unary(
                Request::new(sized(key, 16 * 1024)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        // Past it, read for the router: the status the call's own read gives.
        let read = c
            .unary(
                Request::new(sized(key, 200 * 1024)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(read.code(), Code::ResourceExhausted);
        let in_handler = c
            .unary(
                keyed(sized(key, 200 * 1024), key),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(in_handler.code(), read.code());
        // The budget is whole again: nothing stays counted.
        let reply = c
            .unary(
                Request::new(sized(key, 16 * 1024)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        c.inner().close();
        cluster.stop().await;
    });
}

fn one_byte_budget(server: Server) -> Server {
    server.load_shed(grpc_compio::server::LoadShed::new().max_buffered_bytes(1))
}

#[test]
fn a_slot_past_its_memory_budget_reads_no_message() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, one_byte_budget).await;
        let here = HashPlacement::new(n).key_on(0);
        let c = cluster.client(0);
        // A call keyed by header runs on slot 0, whose handler holds its
        // message for 300 ms: the slot's whole budget.
        let held = futures_util::stream::iter([msg(1)]);
        let holding = c.client_streaming(keyed(held, here), "/test.Shard/Hold", Codec::default());
        let shed = async {
            rt::sleep(Duration::from_millis(100)).await;
            c.unary(
                Request::new(msg(here as i64)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
        };
        let (holding, shed) = futures_util::join!(holding, shed);
        assert_eq!(holding.unwrap().into_inner().value, 1);
        assert_eq!(shed.unwrap_err().code(), Code::ResourceExhausted);
        c.inner().close();
        cluster.stop().await;
    });
}

fn small_windows(server: Server) -> Server {
    server
        .initial_stream_window_size(64 * 1024)
        .initial_connection_window_size(64 * 1024)
}

#[test]
fn concurrent_first_messages_past_the_hold_share_the_connection_window() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, small_windows).await;
        let key = HashPlacement::new(n).key_on(1);
        // One connection, so every read shares its connection window. Each
        // message is past the hold (half a stream window), and together
        // they are past the connection window; small ones go between them.
        let c = cluster.client(0);
        let calls = (0..6).map(|i| {
            let len = if i % 3 == 2 { 200 } else { 60 * 1024 };
            let big = sized(key, len);
            let c = &c;
            async move {
                let input = futures_util::stream::iter([big.clone()]);
                let echoed: Vec<Msg> = c
                    .streaming(Request::new(input), "/test.Shard/Echo", Codec::default())
                    .await
                    .unwrap()
                    .into_inner()
                    .map(Result::unwrap)
                    .collect()
                    .await;
                assert!(echoed[0].pad == big.pad, "{len} bytes arrived whole");
            }
        });
        rt::timeout(
            Duration::from_secs(10),
            futures_util::future::join_all(calls),
        )
        .await
        .expect("no read holds the connection window");
        c.inner().close();
        cluster.stop().await;
    });
}

/// Places every key by hash, after a pause: calls wait in `resolve`.
#[derive(Clone)]
struct Slow(u32);

impl Placement for Slow {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Miss
    }

    fn resolve(
        &self,
        key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<SlotId>>>> {
        let owner = HashPlacement::new(self.0).owner(key.get());
        Box::pin(async move {
            rt::sleep(Duration::from_millis(400)).await;
            Some(owner)
        })
    }
}

#[test]
fn a_message_waiting_to_be_placed_stays_on_the_memory_budget() {
    rt::test(|| async {
        let routing = Routing::Custom(Arc::new(|slot: &SlotContext, server: Server| {
            server
                .load_shed(grpc_compio::server::LoadShed::new().max_buffered_bytes(100 * 1024))
                .route_by(Slow(slot.count()), by_message)
                .add_service(shard(slot))
        }));
        let n = 2;
        let cluster = Cluster::start(n, routing, plain).await;
        let key = HashPlacement::new(n).key_on(1);
        let c = cluster.client(0);
        let call = |m: Msg| c.unary(Request::new(m), "/test.Shard/Where", Codec::default());
        // The first waits 400 ms for its placement, holding 60 KiB; the
        // second, 100 ms later, doesn't fit beside it.
        let first = call(sized(key, 60 * 1024));
        let second = async {
            rt::sleep(Duration::from_millis(100)).await;
            call(sized(key, 60 * 1024)).await
        };
        let (first, second) = futures_util::join!(first, second);
        assert_from(&first.unwrap().into_inner().text, 1);
        assert_eq!(second.unwrap_err().code(), Code::ResourceExhausted);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn first_messages_sent_in_turns_that_fit_the_hold_all_arrive() {
    rt::test(|| async {
        let n = 2;
        let cluster = cluster(n, small_windows).await;
        let key = HashPlacement::new(n).key_on(1);
        // Four first messages of 28 KiB, each within the hold, sent in
        // 1 KiB turns on one connection, as a client that splits them
        // round-robin does: together past the connection window before any
        // is whole.
        let mut send = connect(cluster.addrs[0]).await;
        let mut calls = Vec::new();
        for _ in 0..4 {
            let (response, body) = send
                .send_request(request("/test.Shard/Where", &[]), false)
                .unwrap();
            calls.push((response, body, framed_msg(&sized(key, 28 * 1024))));
        }
        let mut at = 0;
        while at < calls[0].2.len() {
            for (_, body, message) in &mut calls {
                let end = (at + 1024).min(message.len());
                body.send_data(message.slice(at..end), end == message.len())
                    .unwrap();
            }
            at += 1024;
            // Each turn goes out before the next is queued.
            rt::sleep(Duration::from_millis(2)).await;
        }
        let answers = calls
            .into_iter()
            .map(|(response, _, _)| read_answer(response));
        let answers = rt::timeout(
            Duration::from_secs(10),
            futures_util::future::join_all(answers),
        )
        .await
        .expect("no read holds the connection window");
        for answer in answers {
            assert_eq!(answer.grpc().get("grpc-status").unwrap(), "0");
        }
        cluster.stop().await;
    });
}
