//! Each call's spans on both sides: unary and streaming calls, errors, deadlines, cancellation and resets, and GOAWAY on shutdown.

use super::*;

#[test]
fn unary_spans_and_connection_events() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            c.unary(Request::new(num(7)), "/test.Traced/Echo", Codec::default())
                .await
                .unwrap();
            let (server_id, _) =
                both_sides(&cap, "test.Traced/Echo", "unary", Code::Ok, server.addr).await;

            // The handler's events, before and after an await, are in the
            // call's span.
            for message in ["echo handler", "echo handler again"] {
                let events = cap.events(message);
                assert_eq!(events.len(), 1, "{message}");
                assert_eq!(events[0].span, Some(server_id), "{message}");
            }
            assert_eq!(cap.events("echo handler")[0].fields["value"], "7");

            // The call's span is in its connection's.
            let server_span = cap.span(server_id);
            let conn = cap.span(server_span.parent.expect("a parent"));
            assert_eq!(conn.name, "grpc.server.connection");
            assert_eq!(field(&conn, "local"), server.addr.to_string());
            for message in ["connection accepted", "HTTP/2 handshake done"] {
                cap.event_in(message, "grpc.server.connection").await;
            }
            for message in ["connecting", "connected", "HTTP/2 handshake done"] {
                cap.event_in(message, "grpc.client.connection").await;
            }
            let conns = cap.spans("grpc.client.connection");
            assert_eq!(
                field(&conns[0].1, "target"),
                format!("http://{}/", server.addr)
            );
            assert_eq!(field(&conns[0].1, "peer"), server.addr.to_string());

            // Closing: the client says why, and the server sees it go.
            c.inner().close();
            let closing = cap
                .event_in("closing connection", "grpc.client.connection")
                .await;
            assert!(closing.fields["reason"].contains("closed"), "{closing:?}");
            let closed = cap
                .event_in("connection closed", "grpc.server.connection")
                .await;
            assert!(closed.fields.contains_key("reason"), "{closed:?}");
            server.shutdown().await;
        }
    });
}

#[test]
fn streaming_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            let input = futures_util::stream::iter((1..=10).map(num));
            c.client_streaming(Request::new(input), "/test.Traced/Sum", Codec::default())
                .await
                .unwrap();
            let resp = c
                .server_streaming(Request::new(num(3)), "/test.Traced/Count", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().count().await, 3);
            let input = futures_util::stream::iter((1..=5).map(num));
            let resp = c
                .streaming(Request::new(input), "/test.Traced/Double", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().count().await, 5);
            for (method, kind) in [
                ("test.Traced/Sum", "client_streaming"),
                ("test.Traced/Count", "server_streaming"),
                ("test.Traced/Double", "bidi_streaming"),
            ] {
                let (_, client_id) = both_sides(&cap, method, kind, Code::Ok, server.addr).await;
                // Response streams are read outside the span; it closes
                // with the call.
                assert!(cap.span(client_id).closed, "{method}");
            }
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn error_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            let err = c
                .unary(Request::new(num(1)), "/test.Traced/Fail", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::InvalidArgument);
            let (server_id, client_id) = both_sides(
                &cap,
                "test.Traced/Fail",
                "unary",
                Code::InvalidArgument,
                server.addr,
            )
            .await;
            let failed = cap.events("call failed");
            for id in [server_id, client_id] {
                let event = failed.iter().find(|e| e.span == Some(id)).unwrap();
                assert_eq!(event.fields["grpc.message"], "bad value");
            }

            // An unknown method still gets a span on both sides.
            let err = c
                .unary(Request::new(num(1)), "/test.Nope/Echo", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unimplemented);
            let (_, span) = cap.call("grpc.server", "test.Nope/Echo").await;
            assert_eq!(field(&span, "grpc.code"), "Unimplemented");
            assert_eq!(field(&span, "rpc.call_type"), "unknown");
            let (_, span) = cap.call("grpc.client", "test.Nope/Echo").await;
            assert_eq!(field(&span, "grpc.code"), "Unimplemented");

            // A call that never connects ends its span with the failure.
            let nowhere = Client::new(
                Endpoint::from_static("http://127.0.0.1:1")
                    .timeout(Duration::from_millis(200))
                    .connect_lazy(),
            );
            let err = nowhere
                .unary(Request::new(num(1)), "/test.Lost/Echo", Codec::default())
                .await
                .unwrap_err();
            let (_, span) = cap.call("grpc.client", "test.Lost/Echo").await;
            assert_eq!(field(&span, "grpc.code"), format!("{:?}", err.code()));
            assert!(span.closed);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn deadline_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder().timeout(Duration::from_millis(50))).await;
            let c = client(server.addr);
            let err = c
                .unary(Request::new(num(0)), "/test.Traced/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded);
            let (server_id, _) = both_sides(
                &cap,
                "test.Traced/Sleep",
                "unary",
                Code::DeadlineExceeded,
                server.addr,
            )
            .await;
            let took: u64 = field(&cap.span(server_id), "duration_us").parse().unwrap();
            assert!(took >= 50_000, "{took} µs");
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn client_deadline_span() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            // Connect first: the deadline is about the call, and a dial that
            // outlasts it on a slow machine would end the call before the
            // server saw it, so there would be no server span.
            c.inner().ready().await.unwrap();
            let mut req = Request::new(num(0));
            req.set_timeout(Duration::from_millis(50));
            let err = c
                .unary(req, "/test.Traced/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded);
            let (_, span) = cap.call("grpc.client", "test.Traced/Sleep").await;
            assert_eq!(field(&span, "grpc.code"), "DeadlineExceeded");
            // The server's timer and the client's reset race: either ends it.
            let (_, span) = cap.call("grpc.server", "test.Traced/Sleep").await;
            assert!(
                ["DeadlineExceeded", "Cancelled"].contains(&field(&span, "grpc.code")),
                "{span:?}"
            );
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn cancel_and_reset_spans() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);

            // Cancelled by its handle, once the server has the call: a
            // cancel on a timer can come before a slow machine has sent the
            // request, and then the server has no span.
            let mut req = Request::new(num(0));
            let handle = req.cancellation_handle();
            let watching = cap.clone();
            let canceller = rt::spawn(async move {
                while watching.spans("grpc.server").is_empty() {
                    rt::sleep(Duration::from_millis(2)).await;
                }
                handle.cancel();
            });
            let err = c
                .unary(req, "/test.Traced/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Cancelled);
            canceller.await.unwrap();
            both_sides(
                &cap,
                "test.Traced/Sleep",
                "unary",
                Code::Cancelled,
                server.addr,
            )
            .await;

            // A response stream dropped midway: the client resets it.
            let resp = c
                .server_streaming(
                    Request::new(num(0)),
                    "/test.Traced/Forever",
                    Codec::default(),
                )
                .await
                .unwrap();
            let mut s = resp.into_inner();
            assert_eq!(s.message().await.unwrap().unwrap().value, 0);
            drop(s);
            let (_, client_id) = both_sides(
                &cap,
                "test.Traced/Forever",
                "server_streaming",
                Code::Cancelled,
                server.addr,
            )
            .await;
            assert!(cap.span(client_id).closed);
            c.inner().close();
            server.shutdown().await;
        }
    });
}

#[test]
fn goaway_on_shutdown() {
    let (cap, _turn) = capture();
    rt::test(|| {
        let cap = cap.clone();
        async move {
            cap.clear();
            let server = start(Svc, Server::builder()).await;
            let c = client(server.addr);
            c.unary(Request::new(num(1)), "/test.Traced/Echo", Codec::default())
                .await
                .unwrap();
            // The connection is still open: shutting down sends GOAWAY.
            server.shutdown().await;
            let goaway = cap
                .event_in("sending GOAWAY", "grpc.server.connection")
                .await;
            assert!(goaway.fields.contains_key("reason"), "{goaway:?}");
            let received = cap
                .event_in("received GOAWAY", "grpc.client.connection")
                .await;
            assert_eq!(received.fields["reason"], "NO_ERROR");
            cap.event_in("connection closed", "grpc.client.connection")
                .await;
        }
    });
}

// Core routing: a call handed to another core.
