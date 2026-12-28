//! on_end runs exactly once on every path, and panics in interceptors and hooks
//! end only their call.

use super::*;

/// `on_end` runs once, with the status the call ended with, on each way a
/// call ends.
#[test]
fn on_end_runs_exactly_once_on_every_path() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        c.inner().ready().await.unwrap();

        echo(&c, "ok", "hi").await.unwrap();
        assert_eq!(settled(&log, "ok").await, ["end ok Ok"]);

        echo(&c, "fail", "fail").await.unwrap_err();
        assert_eq!(settled(&log, "fail").await, ["end fail Aborted"]);

        echo(&c, "panic", "panic").await.unwrap_err();
        assert_eq!(settled(&log, "panic").await, ["end panic Unknown"]);

        // The client gives up: its call is reset.
        let call = c.unary(
            with_id("cancel", msg("sleep")),
            "/test.Svc/Echo",
            Codec::default(),
        );
        assert!(rt::timeout(Duration::from_millis(50), call).await.is_err());
        assert_eq!(settled(&log, "cancel").await, ["end cancel Cancelled"]);

        // A streaming call the client drops half way.
        let words = stream::iter(["a"].map(msg)).chain(stream::pending());
        let reply = c
            .streaming(with_id("drop", words), "/test.Svc/Upper", Codec::default())
            .await
            .unwrap();
        let mut upper = reply.into_inner();
        assert_eq!(upper.message().await.unwrap().unwrap().text, "A+IN+out");
        drop(upper);
        assert_eq!(settled(&log, "drop").await, ["end drop Cancelled"]);

        server.shutdown().await;
    });
}

/// The deadline passes on the server (its own cap, so the client's reset
/// can't come first).
#[test]
fn on_end_runs_once_at_the_deadline() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .timeout(Duration::from_millis(50))
            .interceptor(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let err = echo(&c, "deadline", "sleep").await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(
            settled(&log, "deadline").await,
            ["end deadline DeadlineExceeded"]
        );
        server.shutdown().await;
    });
}

/// The server closes an old connection (GOAWAY, then the end of the
/// grace): the call cut short ends its hooks once.
#[test]
fn on_end_runs_once_when_the_connection_goes_away() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .max_connection_age(Duration::from_millis(100))
            .max_connection_age_grace(Duration::from_millis(100))
            .interceptor(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let err = c
            .unary(
                with_id("goaway", msg("sleep")),
                "/test.Svc/Echo",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_ne!(err.code(), Code::Ok, "{err:?}");
        assert_eq!(settled(&log, "goaway").await, ["end goaway Cancelled"]);
        server.shutdown().await;
    });
}

/// A panic in an interceptor or in any hook ends that call `Unknown`, as a
/// handler's does, and the connection and server go on.
#[test]
fn a_panic_in_an_interceptor_or_hook_ends_only_that_call() {
    struct PanicsOn(&'static str);
    impl Interceptor for PanicsOn {
        async fn call(&self, call: Call, next: Next<'_>) -> Status {
            if call.headers().get("x-id").is_some_and(|v| v == self.0) {
                panic!("the interceptor panicked");
            }
            next.run(call).await
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Tagging(log.clone()))
            .interceptor(PanicsOn("panic-in-interceptor"))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let cases = [
            ("panic-in-interceptor", "hi"),
            ("request", "panic-in-hook"),
            ("panic-in-headers", "hi"),
            ("panic-in-end", "hi"),
        ];
        for (id, text) in cases {
            let err = echo(&c, id, text).await.unwrap_err();
            assert_eq!(err.code(), Code::Unknown, "{id}: {err:?}");
            assert_eq!(err.message(), "Unexpected error in RPC handling", "{id}");
            assert_eq!(settled(&log, id).await.len(), 1, "{id}");
            // The same connection goes on serving.
            assert_eq!(
                echo(&c, "ok", "hi").await.unwrap().into_inner().text,
                "hi+in+out"
            );
        }
        // A response message that makes the hook panic.
        let err = c
            .server_streaming(
                with_id("response", msg("a boom")),
                "/test.Svc/Split",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner()
            .map(|m| m.map(|m| m.text))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(err[0].as_deref().unwrap(), "a+out");
        let status = err[1].as_ref().unwrap_err();
        assert_eq!(status.code(), Code::Unknown, "{status:?}");
        server.shutdown().await;
    });
}

/// With `HandlerPanics::Propagate`, a hook's panic ends the call `Unknown`,
/// then resumes on the serving slot, as a handler's does.
#[test]
fn with_propagate_a_hook_panic_ends_the_call_then_serve_panics() {
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let serve = Server::builder()
            .listener(listener)
            .handler_panics(HandlerPanics::Propagate)
            .interceptor(Tagging(Log::default()))
            .add_service(Svc(Log::default()))
            .serve();
        let caller = rt::spawn(async move {
            let c = client(addr);
            echo(&c, "ok", "hi").await.unwrap();
            echo(&c, "x", "panic-in-hook").await
        });
        let ended = rt::timeout(
            Duration::from_secs(5),
            AssertUnwindSafe(serve).catch_unwind(),
        )
        .await
        .expect("serve ends with the panic");
        let payload = ended.expect_err("serve panics");
        assert_eq!(
            payload.downcast_ref::<&str>().copied(),
            Some("the hook panicked")
        );
        let status = caller.await.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::Unknown, "{status:?}");
    });
}
