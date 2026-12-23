//! Routing by the request message over HTTP/3: the accepting slot reads the
//! first message off its QUIC stream, and a call for another slot takes it
//! along through the relay.

use grpc_compio::routing::RouteKey;
use grpc_compio::{Code, Status};
use prost::Message;

use super::*;

/// The key is the `value` of the first message.
pub(super) fn by_message(req: &RouteRequest<'_>) -> Route {
    match req.message() {
        None => Route::ReadMessage,
        Some(_) if req.message_missing() => Route::Here,
        Some(bytes) => match Msg::decode(bytes) {
            Ok(m) => Route::Key(RouteKey::from(m.value as u64)),
            Err(_) => Route::Reject(Status::invalid_argument("not a Msg")),
        },
    }
}

pub(super) fn valued(value: i64) -> Msg {
    Msg {
        value,
        ..Msg::default()
    }
}

#[test]
fn http3_calls_route_by_their_message() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start_routed(n, 0, by_message).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let c = cluster.client(accepting);
            for owner in 0..n {
                let key = placement.key_on(owner);
                let reply = c
                    .unary(
                        Request::new(valued(key as i64)),
                        "/test.Shard/Where",
                        Codec::default(),
                    )
                    .await
                    .unwrap();
                let hint = reply.metadata().get("compio-owner-slot").unwrap();
                assert_eq!(hint.to_str().unwrap(), owner.to_string());
                let reply = reply.into_inner();
                assert_from(&reply.text, owner);
                assert_eq!(
                    reply.value, key as i64,
                    "the message went through the relay"
                );
            }
            c.inner().close();
        }
        cluster.stop().await;
    });
}

#[test]
fn http3_streams_past_the_window_route_by_their_first_message() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start_routed(n, 0, by_message).await;
        let key = HashPlacement::new(n).key_on(1) as i64;
        let c = cluster.client(0);
        // The first message alone is past the stream window (1 MiB).
        let input = futures_util::stream::iter((0..4).map(move |i| Msg {
            value: if i == 0 { key } else { 1 },
            pad: vec![7; 512 * 1024 * (i + 1)],
            ..Msg::default()
        }));
        let reply = c
            .client_streaming(Request::new(input), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_from(&reply.text, 1);
        assert_eq!(reply.value, key + 3);
        // Bidirectional, through the relay both ways.
        let input = futures_util::stream::iter([key, 2, 3].map(valued));
        let echoed: Vec<Msg> = c
            .streaming(Request::new(input), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap()
            .into_inner()
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(
            echoed.iter().map(|m| m.value).collect::<Vec<_>>(),
            [key, 2, 3]
        );
        for m in &echoed {
            assert_from(&m.text, 1);
        }
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn an_http3_call_that_never_sends_ends_at_its_deadline() {
    rt::test(|| async {
        let cluster = Cluster::start_routed(2, 0, by_message).await;
        let c = cluster.client(0);
        let mut req = Request::new(futures_util::stream::pending::<Msg>());
        req.set_timeout(Duration::from_millis(200));
        let err = c
            .client_streaming(req, "/test.Shard/Sum", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        // The connection serves on.
        let reply = c
            .unary(
                Request::new(valued(1)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1);
        c.inner().close();
        cluster.stop().await;
    });
}

#[test]
fn an_http3_call_given_up_while_waiting_for_its_message_ends_there() {
    rt::test(|| async {
        let cluster = Cluster::start_routed(2, 0, by_message).await;
        let c = cluster.client(0);
        // The client drops the call before sending anything: it resets it.
        let req = Request::new(futures_util::stream::pending::<Msg>());
        let call = c.client_streaming(req, "/test.Shard/Sum", Codec::default());
        assert!(rt::timeout(Duration::from_millis(100), call).await.is_err());
        // The connection serves on.
        let reply = c
            .unary(
                Request::new(valued(1)),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1);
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
fn concurrent_http3_first_messages_past_the_hold_all_arrive() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start_configured(n, 0, by_message, small_windows).await;
        let key = HashPlacement::new(n).key_on(1) as i64;
        let c = cluster.client(0);
        // Past the hold and, together, past the connection window, with
        // small ones between them.
        let calls = (0..6).map(|i| {
            let len = if i % 3 == 2 { 200 } else { 60 * 1024 };
            let c = &c;
            async move {
                let input = futures_util::stream::iter([Msg {
                    value: key,
                    pad: vec![7; len],
                    ..Msg::default()
                }]);
                let sum = c
                    .client_streaming(Request::new(input), "/test.Shard/Sum", Codec::default())
                    .await
                    .unwrap()
                    .into_inner();
                assert_from(&sum.text, 1);
                assert_eq!(sum.pad.len(), len, "{len} bytes arrived whole");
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
