//! Async closures and functions as interceptors: plain checks that see the
//! whole call, change it, wait, and let it on or end it.

use std::pin::pin;

use futures_util::future::{Either, select};

use super::*;

/// The user a check found, as an extension.
#[derive(Clone)]
struct User(&'static str);

/// Answers with the `User` extension it finds, and "nobody" without one.
struct Who;

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        svc_grpc()
            .unary(call, |req: Request<Msg>| async move {
                let user = req.extensions().get::<User>().map_or("nobody", |u| u.0);
                Ok(Response::new(msg(user)))
            })
            .await
    }
}

/// Lets `/test.Who/Open` through, and any other call with a token.
async fn check(call: &mut Call) -> Result<(), Status> {
    if call.path() == "/test.Who/Open" {
        return Ok(());
    }
    match call.headers().get("authorization") {
        Some(_) => Ok(()),
        None => Err(Status::unauthenticated("no token")),
    }
}

/// A function as a server's interceptor checks every call of the router, by its
/// method and its metadata.
#[test]
fn a_function_checks_every_service_by_method() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(check)
            .add_service(Svc(log.clone()))
            .add_service(Who);
        let server = serve(router).await;
        let c = client(server.addr);
        for path in ["/test.Svc/Echo", "/test.Who/Closed"] {
            let err = c
                .unary(Request::new(msg("hi")), path, Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{path}");
            assert_eq!(err.message(), "no token", "{path}");
        }
        assert!(log.borrow().is_empty(), "the handler ran");
        let open = c
            .unary(Request::new(msg("")), "/test.Who/Open", Codec::default())
            .await;
        assert_eq!(open.unwrap().into_inner().text, "nobody");
        let mut req = Request::new(msg("hi"));
        req.metadata_mut()
            .insert("authorization", "Bearer t".parse().unwrap());
        let reply = c.unary(req, "/test.Svc/Echo", Codec::default()).await;
        assert_eq!(reply.unwrap().into_inner().text, "hi");
        server.shutdown().await;
    });
}

/// What a closure changes in the call's metadata and extensions reaches the
/// closures after it and the handler.
#[test]
fn a_closure_changes_the_call_for_the_handler() {
    rt::test(|| async {
        let router = Server::builder()
            .interceptor(async |call: &mut Call| {
                let token = call.headers_mut().remove("authorization");
                if token.is_some_and(|token| token == "Bearer ann") {
                    call.extensions_mut().insert(User("ann"));
                }
                Ok(())
            })
            .interceptor(async |call: &mut Call| {
                assert!(!call.headers().contains_key("authorization"));
                if let Some(user) = call.extensions().get::<User>() {
                    let user = user.0.parse().unwrap();
                    call.headers_mut().insert("x-user", user);
                }
                Ok(())
            })
            .add_service(Svc(Log::default()))
            .add_service(Who);
        let server = serve(router).await;
        let c = client(server.addr);
        let ask = |path: &'static str| {
            let mut req = Request::new(msg(""));
            req.metadata_mut()
                .insert("authorization", "Bearer ann".parse().unwrap());
            c.unary(req, path, Codec::default())
        };
        let who = ask("/test.Who/AmI").await.unwrap();
        assert_eq!(who.into_inner().text, "ann");
        let echoed = ask("/test.Svc/Echo").await.unwrap();
        assert_eq!(echoed.metadata().get("x-user").unwrap(), "ann");
        server.shutdown().await;
    });
}

/// Logs when a check that waits is dropped.
struct Dropped(Log);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.borrow_mut().push("dropped".into());
    }
}

/// `server` with a check that waits for an hour, and notes in `log` that it
/// runs and that it was dropped.
fn waiting(server: Server, log: &Log) -> grpc_compio::server::Router {
    let waiting = log.clone();
    let mut server = server.interceptor(async move |_: &mut Call| {
        waiting.borrow_mut().push("waits".into());
        let _dropped = Dropped(waiting.clone());
        rt::sleep(Duration::from_secs(3600)).await;
        Ok(())
    });
    server.add_service(Svc(log.clone()))
}

/// A check waits no longer than its call: the deadline and the client's
/// reset drop it, and the handler never runs.
#[test]
fn a_closure_waits_no_longer_than_its_call() {
    rt::test(|| async {
        // The server's own deadline starts as it takes the call, so the
        // check runs by then, however slow the machine is.
        let log = Log::default();
        let capped = Server::builder().timeout(Duration::from_millis(50));
        let server = serve(waiting(capped, &log)).await;
        let c = client(server.addr);
        let call = c.unary(Request::new(msg("hi")), "/test.Svc/Echo", Codec::default());
        assert_eq!(call.await.unwrap_err().code(), Code::DeadlineExceeded);
        until(&log, 2).await;
        assert_eq!(*log.borrow(), ["waits", "dropped"]);
        server.shutdown().await;

        // The client drops its call once the check runs.
        let log = Log::default();
        let server = serve(waiting(Server::builder(), &log)).await;
        let c = client(server.addr);
        let call = c.unary(Request::new(msg("hi")), "/test.Svc/Echo", Codec::default());
        let runs = until(&log, 1);
        assert!(matches!(
            select(pin!(call), pin!(runs)).await,
            Either::Right(_)
        ));
        until(&log, 2).await;
        assert_eq!(*log.borrow(), ["waits", "dropped"]);
        server.shutdown().await;
    });
}

/// Waits until the log has `count` entries.
async fn until(log: &Log, count: usize) {
    rt::timeout(Duration::from_secs(10), async {
        while log.borrow().len() < count {
            rt::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the check was not dropped");
}

/// A closure that panics ends its call `Unknown`, as a handler does, and the
/// connection goes on.
#[test]
fn a_closure_that_panics_ends_only_its_call() {
    rt::test(|| async {
        let router = Server::builder()
            .interceptor(async |call: &mut Call| {
                assert!(!call.headers().contains_key("x-panic"), "as the test asks");
                Ok(())
            })
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let mut req = Request::new(msg("hi"));
        req.metadata_mut().insert("x-panic", "yes".parse().unwrap());
        let err = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unknown, "{err:?}");
        assert_eq!(err.message(), "Unexpected error in RPC handling");
        assert_eq!(echo(&c, "1", "hi").await.unwrap().into_inner().text, "hi");
        server.shutdown().await;
    });
}
