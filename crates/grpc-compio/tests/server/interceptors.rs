//! Server interceptors and call hooks: their order, short-circuits, metadata,
//! messages of every call kind (with compression too), and the end of the
//! call on every path, exactly once.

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
use grpc_compio::server::{HandlerPanics, Listener, ListenerOptions, Server};
use grpc_compio::service::{CallHook, CallType, InterceptedService, Interceptor, Next};
use grpc_compio::{Code, Request, Response, Status};
use prost::Message;

mod closures;
mod ends;
mod order;
mod routers;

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
        match call.path() {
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
                    let plain = WriteOptions::new().compression(false);
                    let last = WriteOptions::new().last_message(true);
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

impl Interceptor for Mark {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        self.1.borrow_mut().push(format!("{}>", self.0));
        let status = next.run(call).await;
        self.1.borrow_mut().push(format!("{}<", self.0));
        status
    }
}

/// Attaches a [`Tag`] to every call, named by the call's `x-id`.
struct Tagging(Log);

impl Interceptor for Tagging {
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

async fn serve(router: grpc_compio::server::Router) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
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
