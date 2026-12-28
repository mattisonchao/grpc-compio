//! Interceptors and hooks around the handler: their order, ending a call early,
//! replacing metadata, rewriting messages and failing calls.

use super::*;

#[test]
fn interceptors_run_in_the_order_added_around_the_handler() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Mark("a", log.clone()))
            .interceptor(Mark("b", log.clone()))
            .add_service(Svc(log.clone()))
            .interceptor(Mark("c", log.clone()));
        let server = serve(router).await;
        let c = client(server.addr);
        assert_eq!(echo(&c, "1", "hi").await.unwrap().into_inner().text, "hi");
        assert_eq!(
            *log.borrow(),
            ["a>", "b>", "c>", "handler", "c<", "b<", "a<"]
        );
        server.shutdown().await;
    });
}

#[test]
fn an_interceptor_can_end_the_call_without_the_handler() {
    struct Deny;
    impl Interceptor for Deny {
        async fn call(&self, call: Call, next: Next<'_>) -> Status {
            match call.headers().get("authorization") {
                Some(_) => next.run(call).await,
                None => Status::permission_denied("no token"),
            }
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let server = serve(
            Server::builder()
                .interceptor(Deny)
                .add_service(Svc(log.clone())),
        )
        .await;
        let c = client(server.addr);
        let err = echo(&c, "1", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), "no token");
        assert!(
            log.borrow().is_empty(),
            "the handler ran: {:?}",
            log.borrow()
        );

        let mut req = with_id("2", msg("hi"));
        req.metadata_mut()
            .insert("authorization", "Bearer t".parse().unwrap());
        let reply = c.unary(req, "/test.Svc/Echo", Codec::default()).await;
        assert_eq!(reply.unwrap().into_inner().text, "hi");
        server.shutdown().await;
    });
}

#[test]
fn an_interceptor_replaces_request_metadata_and_sees_the_call_type() {
    struct Users(Log);
    impl Interceptor for Users {
        async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
            self.0.borrow_mut().push(format!("{:?}", call.call_type()));
            let token = call.headers_mut().remove("authorization");
            if token.is_some() {
                call.headers_mut()
                    .insert("x-user", "alice".parse().unwrap());
            }
            next.run(call).await
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Users(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let mut req = Request::new(msg("hi"));
        req.metadata_mut()
            .insert("authorization", "Bearer t".parse().unwrap());
        let reply = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.metadata().get("x-user").unwrap(), "alice");
        let words = c
            .server_streaming(Request::new(msg("a")), "/test.Svc/Split", Codec::default())
            .await
            .unwrap();
        drop(words);
        assert_eq!(*log.borrow(), ["Some(Unary)", "Some(ServerStreaming)"]);
        server.shutdown().await;
    });
}

/// Every call kind, with and without gzip both ways: the hook rewrites
/// each message, plain bytes, and the response headers.
#[test]
fn hooks_rewrite_messages_of_every_call_kind() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        for encoding in encodings() {
            let mut c = client(server.addr);
            if let Some(encoding) = encoding {
                c = c.send_compressed(encoding).accept_compressed(encoding);
            }
            let reply = echo(&c, "u", "hi").await.unwrap();
            assert_eq!(reply.metadata().get("x-hooked").unwrap(), "yes");
            if encoding.is_some() {
                assert_eq!(reply.metadata().get("grpc-encoding").unwrap(), "gzip");
            }
            assert_eq!(reply.into_inner().text, "hi+in+out");

            let words = stream::iter(["a", "b"].map(msg));
            let reply = c
                .client_streaming(with_id("c", words), "/test.Svc/Concat", Codec::default())
                .await
                .unwrap();
            assert_eq!(reply.into_inner().text, "a+in,b+in+out");

            let reply = c
                .server_streaming(
                    with_id("s", msg("x y")),
                    "/test.Svc/Split",
                    Codec::default(),
                )
                .await
                .unwrap();
            assert_eq!(reply.metadata().get("x-hooked").unwrap(), "yes");
            let got: Vec<String> = reply.into_inner().map(|m| m.unwrap().text).collect().await;
            assert_eq!(got, ["x+out", "y+in+out"]);

            let words = stream::iter(["p", "q"].map(msg));
            let reply = c
                .streaming(with_id("b", words), "/test.Svc/Upper", Codec::default())
                .await
                .unwrap();
            let got: Vec<String> = reply.into_inner().map(|m| m.unwrap().text).collect().await;
            assert_eq!(got, ["P+IN+out", "Q+IN+out"]);
        }
        for id in ["u", "c", "s", "b"] {
            assert_eq!(
                settled(&log, id).await,
                vec![format!("end {id} Ok"); encodings().len()]
            );
        }
        server.shutdown().await;
    });
}

#[test]
fn a_hook_error_ends_the_call_with_its_status() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let err = echo(&c, "bad", "bad").await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
        assert_eq!(settled(&log, "bad").await, ["end bad InvalidArgument"]);
        // The end hook changes what the client gets.
        let err = echo(&c, "rewrite-end", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
        assert_eq!(err.message(), "rewritten");
        server.shutdown().await;
    });
}
