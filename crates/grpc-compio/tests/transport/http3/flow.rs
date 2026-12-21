//! Flow and lifetimes: ping-pong, messages larger than the windows, many concurrent calls, deadlines and dropped response streams.

use super::*;

/// Each request goes out only after the answer to the one before: the
/// server must send a response while its handler waits for the next
/// request (found by grpc-dotnet's ping_pong interop case).
#[test]
fn ping_pong_one_message_at_a_time() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        // A request stream the test feeds by hand: (queued, ended, waker).
        type Feed = Rc<RefCell<(Vec<Num>, bool, Option<std::task::Waker>)>>;
        let feed: Feed = Rc::default();
        let push = |feed: &Feed, n: Option<Num>| {
            let mut f = feed.borrow_mut();
            match n {
                Some(n) => f.0.push(n),
                None => f.1 = true,
            }
            if let Some(w) = f.2.take() {
                w.wake();
            }
        };
        let input = futures_util::stream::poll_fn({
            let feed = feed.clone();
            move |cx| {
                let mut f = feed.borrow_mut();
                if !f.0.is_empty() {
                    return std::task::Poll::Ready(Some(f.0.remove(0)));
                }
                if f.1 {
                    return std::task::Poll::Ready(None);
                }
                f.2 = Some(cx.waker().clone());
                std::task::Poll::Pending
            }
        });
        push(&feed, Some(num(1)));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        for i in 1..=5 {
            let reply = rt::timeout(Duration::from_secs(5), s.message())
                .await
                .expect("an answer before the next request")
                .unwrap()
                .unwrap();
            assert_eq!(reply.value, i * 2);
            if i < 5 {
                push(&feed, Some(num(i + 1)));
            }
        }
        push(&feed, None);
        assert!(s.message().await.unwrap().is_none());
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn messages_larger_than_the_windows() {
    rt::test(|| async {
        // 64 KiB windows each way, 300 KiB messages.
        let server = start(
            Svc::default(),
            Server::builder()
                .initial_stream_window_size(64 * 1024)
                .initial_connection_window_size(256 * 1024),
        )
        .await;
        let endpoint = server
            .endpoint()
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(256 * 1024);
        let c = Client::new(endpoint.connect_lazy());
        let big = |i| Num {
            value: i,
            pad: vec![i as u8; 300 * 1024],
        };
        let input = futures_util::stream::iter((1..=8).map(big));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = 0;
        while let Some(n) = s.message().await.unwrap() {
            got += 1;
            assert_eq!(n.value, got * 2);
            assert_eq!(n.pad, vec![got as u8; 300 * 1024]);
        }
        assert_eq!(got, 8);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn many_concurrent_calls_on_one_connection() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let calls = (0..64).map(|i| {
            let c = c.clone();
            async move {
                c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap()
                    .into_inner()
                    .value
            }
        });
        let got = futures_util::future::join_all(calls).await;
        assert_eq!(got, (0..64).collect::<Vec<_>>());
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded_drops_server_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        let mut req = Request::new(num(0));
        req.set_timeout(Duration::from_millis(50));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_secs(5));
        assert!(
            eventually(&dropped).await,
            "the server handler is dropped too"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn dropping_response_stream_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        assert!(
            eventually(&dropped).await,
            "dropping the response resets the call"
        );
        c.inner().close();
        server.shutdown().await;
    });
}
