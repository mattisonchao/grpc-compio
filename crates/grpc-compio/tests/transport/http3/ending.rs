//! How calls end: abandoned calls, early answers, closed channels, graceful shutdowns and the tail of the last response.

use super::*;

/// A unary call the client abandons once its whole request has gone out:
/// the client stops the response stream, and the server cancels the idle
/// handler at once, as over HTTP/2, rather than at the call's deadline.
#[test]
fn abandoning_a_unary_call_cancels_its_idle_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let (dropped, started) = (svc.dropped.clone(), svc.started.clone());
        let ends = Ends::default();
        let server = start(svc, Server::builder().observer(ends.clone())).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        {
            let call =
                std::pin::pin!(c.unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default()));
            let running = std::pin::pin!(async {
                while !started.get() {
                    rt::sleep(Duration::from_millis(5)).await;
                }
                // Long enough for the end of the request to arrive too.
                rt::sleep(Duration::from_millis(100)).await;
            });
            if let futures_util::future::Either::Left(_) =
                futures_util::future::select(call, running).await
            {
                panic!("the call ended on its own");
            }
        }
        // The call is dropped; its handler is asleep for an hour.
        let abandoned = rt::now();
        while !dropped.get() && rt::now() - abandoned < Duration::from_secs(1) {
            rt::sleep(Duration::from_millis(5)).await;
        }
        assert!(dropped.get(), "the handler is cancelled within 1 s");
        while ends.0.lock().unwrap().is_empty() && rt::now() - abandoned < Duration::from_secs(1) {
            rt::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(*ends.0.lock().unwrap(), [Code::Cancelled]);
        c.inner().close();
        server.shutdown().await;
    });
}

/// A server that answers a bidi call before the request has ended stops
/// the request (STOP_SENDING) while the client has nothing to send, and
/// QUIC tells only a send in flight about it. The call ends with the
/// response instead: the task sending the request stops and drops the
/// request stream, and the connection takes the next call once the stop
/// has arrived.
#[test]
fn an_answer_before_the_end_of_the_request_ends_an_idle_sender() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let dropped = Rc::new(Cell::new(false));
        let guard = Guard(dropped.clone());
        let rest = futures_util::stream::pending::<Num>().map(move |n| {
            let _guard = &guard;
            n
        });
        let input = futures_util::stream::once(async { num(7) }).chain(rest);
        let resp = c
            .streaming(Request::new(input), "/test.Svc/First", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let all = async {
            let first = s.message().await.unwrap().map(|n| n.value);
            (first, s.message().await.unwrap().is_none())
        };
        let answer = rt::timeout(Duration::from_secs(5), all)
            .await
            .expect("the call ends with the server's answer");
        assert_eq!(answer, (Some(7), true));
        assert!(
            eventually(&dropped).await,
            "the request's stream is dropped"
        );
        // Past the server's drain of the request, so its STOP_SENDING has
        // arrived.
        rt::sleep(Duration::from_millis(1500)).await;
        let resp = c
            .unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 3);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn closing_the_channel_cancels_calls() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        let channel = c.inner().clone();
        let closer = rt::spawn(async move {
            rt::sleep(Duration::from_millis(50)).await;
            channel.close();
        });
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        closer.await.unwrap();
        // The server sees the connection go, and drops the handler.
        assert!(eventually(&dropped).await);
        server.shutdown().await;
    });
}

#[test]
fn graceful_shutdown_lets_calls_finish() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(3)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        server.stop.fire();
        let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2]);
        server.serving.await.unwrap().unwrap();
        c.inner().close();
    });
}

/// A call in flight when the shutdown starts gets all of its response, even
/// when QUIC is still sending it after the call has ended: the server
/// doesn't close the connection under it.
#[test]
fn shutdown_delivers_the_tail_of_the_last_response() {
    rt::test(|| async {
        const LEN: usize = 3 << 20;
        let svc = Svc::default();
        let started = svc.started.clone();
        // Windows wide enough that QUIC takes the whole response at once.
        let (stream, connection): (u32, u32) = (8 << 20, 16 << 20);
        let server = start(
            svc,
            Server::builder()
                .initial_stream_window_size(stream)
                .initial_connection_window_size(connection),
        )
        .await;
        let endpoint = server
            .endpoint()
            .initial_stream_window_size(stream)
            .initial_connection_window_size(connection);
        let c = Client::new(endpoint.connect_lazy());
        let call = rt::spawn({
            let c = c.clone();
            async move {
                c.unary(
                    Request::new(num(LEN as i64)),
                    "/test.Svc/Slow",
                    Codec::default(),
                )
                .await
            }
        });
        assert!(eventually(&started).await, "the call never started");
        server.stop.fire();
        let reply = rt::timeout(Duration::from_secs(10), call)
            .await
            .expect("no response in 10 s")
            .unwrap()
            .expect("the response was cut off");
        assert_eq!(reply.into_inner().pad.len(), LEN);
        server.serving.await.unwrap().unwrap();
        c.inner().close();
    });
}
