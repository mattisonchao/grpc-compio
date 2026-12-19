//! Server layers and call hooks: their order, short-circuits, metadata,
//! messages of every call kind (with compression too), and the end of the
//! call on every path, exactly once. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use std::cell::RefCell;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use futures_util::{FutureExt, StreamExt, stream};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::CompressionEncoding;
use grpc_compio::codec::{Outgoing, ProstCodec, Streaming, WriteOptions};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallHook, CallType, Layer, Layered, Next};
use grpc_compio::transport::{HandlerPanics, Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};
use prost::Message;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

fn msg(text: &str) -> Msg {
    Msg { text: text.into() }
}

type Codec = ProstCodec<Msg, Msg>;

type Log = Rc<RefCell<Vec<String>>>;

/// Echo (unary), Concat (client streaming), Split (server streaming) and
/// Upper (bidi), with every encoding on. Echo of "sleep" never answers,
/// "fail" fails `Aborted`, "panic" panics; any call puts `handler` in the log.
struct Svc(Log);

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

/// The encodings the tests try: none, and gzip when built with it.
fn encodings() -> Vec<Option<CompressionEncoding>> {
    vec![
        None,
        #[cfg(feature = "gzip")]
        Some(CompressionEncoding::Gzip),
    ]
}

/// The service's helper, with gzip both ways when built with it.
#[allow(clippy::let_and_return)]
fn svc_grpc() -> Grpc<Codec> {
    let grpc = Grpc::new(Codec::default());
    #[cfg(feature = "gzip")]
    let grpc = grpc
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    grpc
}

impl Service for Svc {
    fn call_type(&self, method: &str) -> Option<CallType> {
        Some(match method {
            "/test.Svc/Concat" => CallType::ClientStreaming,
            "/test.Svc/Split" => CallType::ServerStreaming,
            "/test.Svc/Upper" => CallType::BidiStreaming,
            _ => CallType::Unary,
        })
    }

    async fn call(&self, call: Call) -> Status {
        self.0.borrow_mut().push("handler".into());
        let mut grpc = svc_grpc();
        match call.method() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let user = req.metadata().get("x-user").cloned();
                    let text = req.into_inner().text;
                    // The test hook appends `+in` to request messages.
                    match text.trim_end_matches("+in") {
                        "sleep" => rt::sleep(Duration::from_secs(3600)).await,
                        "fail" => return Err(Status::aborted("failed")),
                        "panic" => panic!("the handler panicked"),
                        _ => {}
                    }
                    let mut resp = Response::new(msg(&text));
                    if let Some(user) = user {
                        resp.metadata_mut().insert("x-user", user);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Svc/Concat" => {
                grpc.client_streaming(call, |req: Request<Streaming<Msg>>| async move {
                    let mut s = req.into_inner();
                    let mut all = Vec::new();
                    while let Some(m) = s.message().await? {
                        all.push(m.text);
                    }
                    Ok(Response::new(msg(&all.join(","))))
                })
                .await
            }
            "/test.Svc/Split" => {
                grpc.server_streaming(call, |req: Request<Msg>| async move {
                    let words: Vec<Result<Msg, Status>> = req
                        .into_inner()
                        .text
                        .split(' ')
                        .map(|w| Ok(msg(w)))
                        .collect();
                    Ok(Response::new(stream::iter(words)))
                })
                .await
            }
            // Messages with write options: the first uncompressed, the third
            // the last (the fourth is never sent).
            "/test.Svc/Opts" => {
                grpc.server_streaming(call, |_req: Request<Msg>| async move {
                    let plain = WriteOptions::new().with_no_compression();
                    let last = WriteOptions::new().with_last_message();
                    Ok(Response::new(stream::iter([
                        Ok(Outgoing::new(msg("a"), plain)),
                        Ok(Outgoing::from(msg("b"))),
                        Ok(Outgoing::new(msg("c"), last)),
                        Ok(Outgoing::from(msg("never"))),
                    ])))
                })
                .await
            }
            "/test.Svc/Upper" => {
                grpc.streaming(call, |req: Request<Streaming<Msg>>| async move {
                    let s = req.into_inner();
                    Ok(Response::new(
                        s.map(|m| m.map(|m| msg(&m.text.to_uppercase()))),
                    ))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Logs `<name>>` on the way in and `<name><` on the way out.
struct Mark(&'static str, Log);

impl Layer for Mark {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        self.1.borrow_mut().push(format!("{}>", self.0));
        let status = next.run(call).await;
        self.1.borrow_mut().push(format!("{}<", self.0));
        status
    }
}

/// Attaches a [`Tag`] to every call, named by the call's `x-id`.
struct Tagging(Log);

impl Layer for Tagging {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        let id = call
            .headers()
            .get("x-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-")
            .to_owned();
        call.hook(Tag(id, self.0.clone()));
        next.run(call).await
    }
}

/// Appends `+in` to each request message and `+out` to each response
/// message, adds `x-hooked` to the response headers, and logs the end as
/// `end <id> <code>`. Panics where the message text says so.
struct Tag(String, Log);

fn rewrite(message: Bytes, suffix: &str) -> Result<Bytes, Status> {
    let mut m = Msg::decode(message).map_err(|e| Status::internal(e.to_string()))?;
    match m.text.as_str() {
        "bad" => return Err(Status::invalid_argument("bad message")),
        "panic-in-hook" => panic!("the hook panicked"),
        _ => {}
    }
    m.text.push_str(suffix);
    Ok(m.encode_to_vec().into())
}

impl CallHook for Tag {
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        rewrite(message, "+in")
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        if Msg::decode(message.clone()).is_ok_and(|m| m.text.starts_with("boom")) {
            panic!("the response hook panicked");
        }
        rewrite(message, "+out")
    }

    fn on_response_headers(&self, metadata: &mut MetadataMap) {
        if self.0 == "panic-in-headers" {
            panic!("the header hook panicked");
        }
        metadata.insert("x-hooked", "yes".parse().unwrap());
    }

    fn on_end(&self, status: &mut Status) {
        self.1
            .borrow_mut()
            .push(format!("end {} {:?}", self.0, status.code()));
        match self.0.as_str() {
            "panic-in-end" => panic!("the end hook panicked"),
            "rewrite-end" => *status = Status::resource_exhausted("rewritten"),
            _ => {}
        }
    }
}

async fn serve(router: grpc_compio::transport::Router) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

fn client(addr: std::net::SocketAddr) -> Client<Channel> {
    Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    )
}

fn with_id<T>(id: &str, message: T) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut().insert("x-id", id.parse().unwrap());
    req
}

async fn echo(client: &Client<Channel>, id: &str, text: &str) -> Result<Response<Msg>, Status> {
    rt::timeout(
        Duration::from_secs(5),
        client.unary(with_id(id, msg(text)), "/test.Svc/Echo", Codec::default()),
    )
    .await
    .expect("an answer in time")
}

/// The `end <id> ...` entries of the log.
fn ends(log: &Log, id: &str) -> Vec<String> {
    let prefix = format!("end {id} ");
    log.borrow()
        .iter()
        .filter(|e| e.starts_with(&prefix))
        .cloned()
        .collect()
}

/// Waits until the call `id` has ended on the server, then a little longer
/// (so a second end would show), and gives its end entries.
async fn settled(log: &Log, id: &str) -> Vec<String> {
    rt::timeout(Duration::from_secs(10), async {
        while ends(log, id).is_empty() {
            rt::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the call did not end on the server");
    rt::sleep(Duration::from_millis(50)).await;
    ends(log, id)
}

#[test]
fn layers_run_in_the_order_added_around_the_handler() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .layer(Mark("a", log.clone()))
            .layer(Mark("b", log.clone()))
            .add_service(Svc(log.clone()))
            .layer(Mark("c", log.clone()));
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
fn a_layer_can_end_the_call_without_the_handler() {
    struct Deny;
    impl Layer for Deny {
        async fn call(&self, call: Call, next: Next<'_>) -> Status {
            match call.headers().get("authorization") {
                Some(_) => next.run(call).await,
                None => Status::permission_denied("no token"),
            }
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let server = serve(Server::builder().layer(Deny).add_service(Svc(log.clone()))).await;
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
fn a_layer_replaces_request_metadata_and_sees_the_call_type() {
    struct Users(Log);
    impl Layer for Users {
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
            .layer(Users(log.clone()))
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
            .layer(Tagging(log.clone()))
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
            .layer(Tagging(log.clone()))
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

/// `on_end` runs once, with the status the call ended with, on each way a
/// call ends.
#[test]
fn on_end_runs_exactly_once_on_every_path() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .layer(Tagging(log.clone()))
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
            .layer(Tagging(log.clone()))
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
            .layer(Tagging(log.clone()))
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

/// A panic in a layer or in any hook ends that call `Unknown`, as a
/// handler's does, and the connection and server go on.
#[test]
fn a_panic_in_a_layer_or_hook_ends_only_that_call() {
    struct PanicsOn(&'static str);
    impl Layer for PanicsOn {
        async fn call(&self, call: Call, next: Next<'_>) -> Status {
            if call.headers().get("x-id").is_some_and(|v| v == self.0) {
                panic!("the layer panicked");
            }
            next.run(call).await
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .layer(Tagging(log.clone()))
            .layer(PanicsOn("panic-in-layer"))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        let cases = [
            ("panic-in-layer", "hi"),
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
/// then resumes on the serving core, as a handler's does.
#[test]
fn with_propagate_a_hook_panic_ends_the_call_then_serve_panics() {
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let serve = Server::builder()
            .handler_panics(HandlerPanics::Propagate)
            .layer(Tagging(Log::default()))
            .add_service(Svc(Log::default()))
            .serve_with_listener(listener, std::future::pending());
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

#[test]
fn router_layers_wrap_the_fallback_and_layered_wraps_one_service() {
    struct Fallback;
    impl Service for Fallback {
        fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
            std::future::ready(Status::not_found(call.method().to_owned()))
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .add_service(Layered::new(Svc(log.clone()), Mark("svc", log.clone())))
            .fallback(Fallback)
            .layer(Mark("all", log.clone()));
        let server = serve(router).await;
        let c = client(server.addr);
        echo(&c, "1", "hi").await.unwrap();
        let err = c
            .unary(Request::new(msg("")), "/other.Svc/M", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert_eq!(
            *log.borrow(),
            ["all>", "svc>", "handler", "svc<", "all<", "all>", "all<"]
        );
        server.shutdown().await;
    });
}

/// An interceptor as a server layer checks every call of the router.
#[test]
fn an_interceptor_as_a_layer_checks_every_service() {
    fn check(request: Request<()>) -> Result<Request<()>, Status> {
        match request.metadata().get("authorization") {
            Some(_) => Ok(request),
            None => Err(Status::unauthenticated("no token")),
        }
    }
    struct Other;
    impl NamedService for Other {
        const NAME: &'static str = "test.Other";
    }
    impl Service for Other {
        fn call<'a>(&'a self, _call: Call) -> impl Future<Output = Status> + 'a {
            std::future::ready(Status::ok(""))
        }
    }
    rt::test(|| async {
        let router = Server::builder()
            .layer(grpc_compio::service::Intercept(check))
            .add_service(Svc(Log::default()))
            .add_service(Other);
        let server = serve(router).await;
        let c = client(server.addr);
        for path in ["/test.Svc/Echo", "/test.Other/M"] {
            let err = c
                .unary(Request::new(msg("hi")), path, Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{path}");
        }
        let mut req = Request::new(msg("hi"));
        req.metadata_mut()
            .insert("authorization", "Bearer t".parse().unwrap());
        let reply = c.unary(req, "/test.Svc/Echo", Codec::default()).await;
        assert_eq!(reply.unwrap().into_inner().text, "hi");
        server.shutdown().await;
    });
}

/// A response message sent uncompressed by its write options still passes
/// the hooks as plain bytes, and goes out with the compressed flag off; a
/// message sent as the last ends the call once.
#[cfg(feature = "gzip")]
#[test]
fn hooks_see_messages_with_write_options() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .layer(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let mut send = connect(server.addr).await;
        let req = request(
            "/test.Svc/Opts",
            &[("grpc-accept-encoding", "gzip"), ("x-id", "opts")],
        );
        let answer = call(&mut send, req, framed_msg(&msg("go"))).await;
        assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
        let mut data = answer.data.clone();
        let mut got = Vec::new();
        while !data.is_empty() {
            let compressed = data[0] == 1;
            let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
            let body = data.slice(5..5 + len);
            data = data.slice(5 + len..);
            let plain = if compressed {
                use std::io::Read;
                let mut out = Vec::new();
                flate2::read::GzDecoder::new(&body[..])
                    .read_to_end(&mut out)
                    .unwrap();
                Bytes::from(out)
            } else {
                body
            };
            got.push((Msg::decode(plain).unwrap().text, compressed));
        }
        assert_eq!(
            got,
            [
                ("a+out".to_owned(), false),
                ("b+out".to_owned(), true),
                ("c+out".to_owned(), true)
            ]
        );
        assert_eq!(settled(&log, "opts").await, ["end opts Ok"]);
        server.shutdown().await;
    });
}

/// A call the server sheds for overload never reaches a layer: it ends
/// `RESOURCE_EXHAUSTED` before the layers, as before authorization.
#[test]
fn a_shed_call_never_reaches_the_layers() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .load_shed(grpc_compio::transport::LoadShed::new().max_calls(1))
            .layer(Mark("layer", log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        c.inner().ready().await.unwrap();
        // The core's one running call.
        let busy = {
            let c = c.clone();
            rt::spawn(async move { echo(&c, "busy", "sleep").await })
        };
        rt::timeout(Duration::from_secs(5), async {
            while log.borrow().is_empty() {
                rt::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("the first call starts");
        let err = echo(&c, "shed", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
        assert_eq!(*log.borrow(), ["layer>"], "only the running call");
        drop(busy);
        server.shutdown().await;
    });
}
