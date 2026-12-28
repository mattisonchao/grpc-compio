//! Client layers and call hooks: their order, failing a call without
//! sending it, retrying the opening, metadata, messages of every call kind
//! (with compression too), and the end of the call on every path, exactly
//! once.

use crate::common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use futures_util::{StreamExt, stream};
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client};
use grpc_compio::codec::CompressionEncoding;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallHook, ClientLayer, ClientNext};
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

/// Echo (unary; echoes `x-user` back, "sleep" never answers, "fail" fails
/// `Aborted`), Concat, Split and Upper, with gzip on; counts its calls.
struct Svc(Rc<Cell<u32>>);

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
    async fn call(&self, call: Call) -> Status {
        self.0.set(self.0.get() + 1);
        let mut grpc = svc_grpc();
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let user = req.metadata().get("x-user").cloned();
                    let text = req.into_inner().text;
                    match text.trim_end_matches("+req") {
                        "sleep" => rt::sleep(Duration::from_secs(3600)).await,
                        "fail" => return Err(Status::aborted("failed")),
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

/// Logs `<name>>` before it opens the call and `<name><` after.
struct Mark(&'static str, Log);

impl ClientLayer for Mark {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        self.1.borrow_mut().push(format!("{}>", self.0));
        let opened = next.run(path, request).await;
        self.1.borrow_mut().push(format!("{}<", self.0));
        opened
    }
}

/// Attaches a [`Tag`] to every call, named by the call's `x-id`.
struct Tagging(Log);

impl ClientLayer for Tagging {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let id = request
            .metadata()
            .get("x-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-")
            .to_owned();
        let stream = next.run(path, request).await?;
        stream.hook(Tag(id, self.0.clone()));
        Ok(stream)
    }
}

/// Appends `+req` to each request message and `+resp` to each response
/// message, adds `x-seen` to the response headers, and logs the end as
/// `end <id> <code>`. Fails or panics where the text says so.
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
        rewrite(message, "+req")
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        if Msg::decode(message.clone()).is_ok_and(|m| m.text.starts_with("boom")) {
            panic!("the response hook panicked");
        }
        rewrite(message, "+resp")
    }

    fn on_response_headers(&self, metadata: &mut MetadataMap) {
        metadata.insert("x-seen", "yes".parse().unwrap());
    }

    fn on_end(&self, status: &mut Status) {
        self.1
            .borrow_mut()
            .push(format!("end {} {:?}", self.0, status.code()));
        if self.0 == "rewrite-end" {
            *status = Status::data_loss("rewritten");
        }
    }
}

fn channel(addr: std::net::SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
}

fn with_id<T>(id: &str, message: T) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut().insert("x-id", id.parse().unwrap());
    req
}

async fn echo<S: grpc_compio::client::GrpcService>(
    client: &Client<S>,
    id: &str,
    text: &str,
) -> Result<Response<Msg>, Status> {
    rt::timeout(
        Duration::from_secs(5),
        client.unary(with_id(id, msg(text)), "/test.Svc/Echo", Codec::default()),
    )
    .await
    .expect("an answer in time")
}

fn ends(log: &Log, id: &str) -> Vec<String> {
    let prefix = format!("end {id} ");
    log.borrow()
        .iter()
        .filter(|e| e.starts_with(&prefix))
        .cloned()
        .collect()
}

#[test]
fn layers_run_in_the_order_added() {
    rt::test(|| async {
        let calls = Rc::default();
        let server = start(Svc(calls), Server::builder()).await;
        let log = Log::default();
        let plain = channel(server.addr);
        let layered = plain
            .clone()
            .layer(Mark("a", log.clone()))
            .layer(Mark("b", log.clone()));
        echo(&Client::new(layered), "1", "hi").await.unwrap();
        assert_eq!(*log.borrow(), ["a>", "b>", "b<", "a<"]);
        // The channel it came from has no layers.
        echo(&Client::new(plain), "2", "hi").await.unwrap();
        assert_eq!(log.borrow().len(), 4);
        server.shutdown().await;
    });
}

#[test]
fn a_layer_fails_the_call_without_sending_it_or_adds_metadata() {
    struct Auth;
    impl ClientLayer for Auth {
        async fn call(
            &self,
            path: &str,
            mut request: Request<()>,
            next: ClientNext<'_>,
        ) -> Result<ClientStream, Status> {
            if request.metadata().get("x-id").is_some_and(|v| v == "deny") {
                return Err(Status::unauthenticated("no credentials"));
            }
            request
                .metadata_mut()
                .insert("x-user", "alice".parse().unwrap());
            next.run(path, request).await
        }
    }
    rt::test(|| async {
        let calls = Rc::new(Cell::new(0));
        let server = start(Svc(calls.clone()), Server::builder()).await;
        let client = Client::new(channel(server.addr).layer(Auth));
        let err = echo(&client, "deny", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert_eq!(calls.get(), 0, "the call went out");
        let reply = echo(&client, "ok", "hi").await.unwrap();
        assert_eq!(reply.metadata().get("x-user").unwrap(), "alice");
        assert_eq!(calls.get(), 1);
        server.shutdown().await;
    });
}

/// A layer opens the call again when the opening fails `Unavailable`.
#[test]
fn a_layer_retries_an_opening_that_fails() {
    struct Retry(Rc<Cell<u32>>);
    impl ClientLayer for Retry {
        async fn call(
            &self,
            path: &str,
            request: Request<()>,
            next: ClientNext<'_>,
        ) -> Result<ClientStream, Status> {
            let metadata = request.metadata().clone();
            let mut request = Some(request);
            loop {
                self.0.set(self.0.get() + 1);
                let attempt = request.take().unwrap_or_else(|| {
                    Request::from_parts(metadata.clone(), Default::default(), ())
                });
                match next.run(path, attempt).await {
                    Err(status) if status.code() == Code::Unavailable && self.0.get() < 3 => {
                        rt::sleep(Duration::from_millis(10)).await;
                    }
                    opened => return opened,
                }
            }
        }
    }
    rt::test(|| async {
        let refusing = Refusing::new("10.0.9.1");
        let attempts = Rc::new(Cell::new(0));
        let client = Client::new(channel(refusing.addr).layer(Retry(attempts.clone())));
        let err = echo(&client, "1", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert_eq!(attempts.get(), 3);
        refusing.release();

        // Opened at once: no retry.
        let server = start(Svc(Rc::default()), Server::builder()).await;
        let attempts = Rc::new(Cell::new(0));
        let client = Client::new(channel(server.addr).layer(Retry(attempts.clone())));
        echo(&client, "2", "hi").await.unwrap();
        assert_eq!(attempts.get(), 1);
        server.shutdown().await;
    });
}

/// Every call kind, with and without gzip both ways: the hook rewrites
/// each message, plain bytes, and the response headers.
#[test]
fn hooks_rewrite_messages_of_every_call_kind() {
    rt::test(|| async {
        let server = start(Svc(Rc::default()), Server::builder()).await;
        let log = Log::default();
        for encoding in encodings() {
            let mut c = Client::new(channel(server.addr).layer(Tagging(log.clone())));
            if let Some(encoding) = encoding {
                c = c.send_compressed(encoding).accept_compressed(encoding);
            }
            let reply = echo(&c, "u", "hi").await.unwrap();
            assert_eq!(reply.metadata().get("x-seen").unwrap(), "yes");
            assert_eq!(reply.into_inner().text, "hi+req+resp");

            let words = stream::iter(["a", "b"].map(msg));
            let reply = c
                .client_streaming(with_id("c", words), "/test.Svc/Concat", Codec::default())
                .await
                .unwrap();
            assert_eq!(reply.into_inner().text, "a+req,b+req+resp");

            let reply = c
                .server_streaming(
                    with_id("s", msg("x y")),
                    "/test.Svc/Split",
                    Codec::default(),
                )
                .await
                .unwrap();
            let got: Vec<String> = reply.into_inner().map(|m| m.unwrap().text).collect().await;
            assert_eq!(got, ["x+resp", "y+req+resp"]);

            let words = stream::iter(["p", "q"].map(msg));
            let reply = c
                .streaming(with_id("b", words), "/test.Svc/Upper", Codec::default())
                .await
                .unwrap();
            assert_eq!(reply.metadata().get("x-seen").unwrap(), "yes");
            let got: Vec<String> = reply.into_inner().map(|m| m.unwrap().text).collect().await;
            assert_eq!(got, ["P+REQ+resp", "Q+REQ+resp"]);
        }
        for id in ["u", "c", "s", "b"] {
            assert_eq!(
                ends(&log, id),
                vec![format!("end {id} Ok"); encodings().len()]
            );
        }
        server.shutdown().await;
    });
}

/// `on_end` runs once, with the status the caller gets, on each way a call
/// ends; a change to it is what the caller gets.
#[test]
fn on_end_runs_exactly_once_on_every_path() {
    rt::test(|| async {
        let server = start(Svc(Rc::default()), Server::builder()).await;
        let log = Log::default();
        let c = Client::new(channel(server.addr).layer(Tagging(log.clone())));

        echo(&c, "ok", "hi").await.unwrap();
        assert_eq!(ends(&log, "ok"), ["end ok Ok"]);

        echo(&c, "fail", "fail").await.unwrap_err();
        assert_eq!(ends(&log, "fail"), ["end fail Aborted"]);

        let err = echo(&c, "bad", "bad").await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
        assert_eq!(ends(&log, "bad"), ["end bad InvalidArgument"]);

        let err = echo(&c, "rewrite-end", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::DataLoss, "{err:?}");
        assert_eq!(ends(&log, "rewrite-end"), ["end rewrite-end Ok"]);

        let mut req = with_id("deadline", msg("sleep"));
        req.set_timeout(Duration::from_millis(50));
        let err = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(ends(&log, "deadline"), ["end deadline DeadlineExceeded"]);

        // The caller drops the call.
        let call = c.unary(
            with_id("drop", msg("sleep")),
            "/test.Svc/Echo",
            Codec::default(),
        );
        assert!(rt::timeout(Duration::from_millis(50), call).await.is_err());
        assert_eq!(ends(&log, "drop"), ["end drop Cancelled"]);

        // A response stream dropped half way.
        let words = stream::iter(["a"].map(msg)).chain(stream::pending());
        let reply = c
            .streaming(
                with_id("stream", words),
                "/test.Svc/Upper",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut upper = reply.into_inner();
        assert_eq!(upper.message().await.unwrap().unwrap().text, "A+REQ+resp");
        drop(upper);
        rt::sleep(Duration::from_millis(20)).await;
        assert_eq!(ends(&log, "stream"), ["end stream Cancelled"]);

        server.shutdown().await;
        rt::sleep(Duration::from_millis(20)).await;
        assert!(
            log.borrow().iter().all(|e| e.starts_with("end ")),
            "{:?}",
            log.borrow()
        );
        assert_eq!(log.borrow().len(), 7, "{:?}", log.borrow());
    });
}

/// A panic in a client layer or hook fails that call `Unknown`, not the
/// caller; the channel goes on.
#[test]
fn a_panic_in_a_layer_or_hook_fails_only_that_call() {
    struct Panics;
    impl ClientLayer for Panics {
        async fn call(
            &self,
            path: &str,
            request: Request<()>,
            next: ClientNext<'_>,
        ) -> Result<ClientStream, Status> {
            if request
                .metadata()
                .get("x-id")
                .is_some_and(|v| v == "panic-in-layer")
            {
                panic!("the layer panicked");
            }
            next.run(path, request).await
        }
    }
    rt::test(|| async {
        let server = start(Svc(Rc::default()), Server::builder()).await;
        let log = Log::default();
        let c = Client::new(
            channel(server.addr)
                .layer(Tagging(log.clone()))
                .layer(Panics),
        );
        for (id, text) in [("panic-in-layer", "hi"), ("request", "panic-in-hook")] {
            let err = echo(&c, id, text).await.unwrap_err();
            assert_eq!(err.code(), Code::Unknown, "{id}: {err:?}");
            assert_eq!(
                echo(&c, "ok", "hi").await.unwrap().into_inner().text,
                "hi+req+resp"
            );
        }
        // The response message makes the hook panic.
        let err = c
            .server_streaming(
                with_id("response", msg("x boom")),
                "/test.Svc/Split",
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner()
            .map(|m| m.map(|m| m.text))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(err[0].as_deref().unwrap(), "x+resp");
        assert_eq!(err[1].as_ref().unwrap_err().code(), Code::Unknown);
        assert_eq!(ends(&log, "response"), ["end response Unknown"]);
        server.shutdown().await;
    });
}

/// An interceptor as a client layer sees every call of the channel.
#[test]
fn an_interceptor_as_a_layer_adds_metadata() {
    fn user(mut request: Request<()>) -> Result<Request<()>, Status> {
        request
            .metadata_mut()
            .insert("x-user", "bob".parse().unwrap());
        Ok(request)
    }
    rt::test(|| async {
        let server = start(Svc(Rc::default()), Server::builder()).await;
        let c = Client::new(
            channel(server.addr).layer(grpc_compio::service::InterceptorLayer::new(user)),
        );
        let reply = echo(&c, "1", "hi").await.unwrap();
        assert_eq!(reply.metadata().get("x-user").unwrap(), "bob");
        server.shutdown().await;
    });
}

/// A closure as a client layer sees every call of the channel, with its
/// method: it adds metadata to one, and fails another without sending it.
#[test]
fn a_closure_changes_or_fails_calls_by_method() {
    rt::test(|| async {
        let calls = Rc::new(Cell::new(0));
        let server = start(Svc(calls.clone()), Server::builder()).await;
        let user = MetadataValue::from_static("bob");
        let c = Client::new(channel(server.addr).layer(
            async move |path: &str, request: &mut Request<()>| {
                if path != "/test.Svc/Echo" {
                    return Err(Status::permission_denied(path));
                }
                request.metadata_mut().insert("x-user", user.clone());
                Ok(())
            },
        ));
        let reply = echo(&c, "1", "hi").await.unwrap();
        assert_eq!(reply.metadata().get("x-user").unwrap(), "bob");
        let err = c
            .server_streaming(Request::new(msg("a")), "/test.Svc/Split", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(err.message(), "/test.Svc/Split");
        assert_eq!(calls.get(), 1, "the refused call went out");
        server.shutdown().await;
    });
}

/// Answers with each request message's text and whether it came
/// compressed, as `text:flag,...`.
#[cfg(feature = "gzip")]
struct Flags;

#[cfg(feature = "gzip")]
impl NamedService for Flags {
    const NAME: &'static str = "test.Flags";
}

#[cfg(feature = "gzip")]
impl Service for Flags {
    async fn call(&self, mut call: Call) -> Status {
        call.requests.set_encoding(Some(CompressionEncoding::Gzip));
        let mut seen = Vec::new();
        loop {
            match call.requests.message().await {
                Ok(Some(m)) => {
                    let flag = u8::from(call.requests.is_last_message_compressed());
                    seen.push(format!("{}:{flag}", Msg::decode(m).unwrap().text));
                }
                Ok(None) => break,
                Err(status) => return status,
            }
        }
        match call
            .responses
            .send_message(msg(&seen.join(",")).encode_to_vec().into())
            .await
        {
            Ok(()) => Status::ok(""),
            Err(status) => status,
        }
    }
}

/// A request message sent uncompressed by its write options still passes
/// the hooks as plain bytes, and goes out with the compressed flag off; a
/// message sent as the last ends the request, and the call ends once.
#[cfg(feature = "gzip")]
#[test]
fn hooks_see_messages_with_write_options() {
    use grpc_compio::codec::{Outgoing, WriteOptions};
    rt::test(|| async {
        let server = start(Flags, Server::builder()).await;
        let log = Log::default();
        let c = Client::new(channel(server.addr).layer(Tagging(log.clone())))
            .send_compressed(CompressionEncoding::Gzip);
        let requests = stream::iter([
            Outgoing::new(msg("a"), WriteOptions::new().compression(false)),
            Outgoing::from(msg("b")),
            Outgoing::new(msg("c"), WriteOptions::new().last_message(true)),
            Outgoing::from(msg("never")),
        ]);
        let reply = c
            .client_streaming(with_id("opts", requests), "/test.Flags/M", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().text, "a+req:0,b+req:1,c+req:1+resp");
        assert_eq!(ends(&log, "opts"), ["end opts Ok"]);
        server.shutdown().await;
    });
}

/// A client-streaming request message over the client's
/// `max_encoding_message_size` fails the call, and `on_end` sees that
/// status: the request doesn't end early with the server answering OK for
/// the messages before it.
#[test]
fn an_oversized_streamed_request_fails_the_call() {
    rt::test(|| async {
        let server = start(Svc(Rc::default()), Server::builder()).await;
        let log = Log::default();
        let c = Client::new(channel(server.addr).layer(Tagging(log.clone())))
            .max_encoding_message_size(4);
        let words = stream::iter(["a", "much too long"].map(msg));
        let got = c
            .client_streaming(with_id("big", words), "/test.Svc/Concat", Codec::default())
            .await;
        let err = got.expect_err("the oversized message was dropped silently");
        assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
        assert_eq!(ends(&log, "big"), ["end big ResourceExhausted"]);
        server.shutdown().await;
    });
}
