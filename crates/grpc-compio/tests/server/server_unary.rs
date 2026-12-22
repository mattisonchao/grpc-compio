//! The server end to end, with a hand-written service and a raw h2 client.
//!

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use grpc_compio::codec::{ProstCodec, message_prefix};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Response, Status};
use http::{HeaderMap, Request};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

/// Set when a handler future is dropped before it finishes.
#[derive(Clone, Default)]
struct Dropped(Rc<Cell<bool>>);

struct DropGuard(Dropped);

impl Drop for DropGuard {
    fn drop(&mut self) {
        self.0.0.set(true);
    }
}

#[derive(Clone, Default)]
struct Echo {
    dropped: Dropped,
}

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(ProstCodec::<Msg, Msg>::default());
        match call.path() {
            "/test.Echo/Say" => {
                grpc.unary(call, |req| async move {
                    let echo = req.metadata().get("x-echo").cloned();
                    let mut resp = Response::new(Msg {
                        text: format!("echo: {}", req.into_inner().text),
                    });
                    if let Some(v) = echo {
                        resp.metadata_mut().insert("x-echo", v);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Echo/Fail" => {
                grpc.unary(call, |_req| async {
                    let mut status = Status::not_found("no such thing: café 100%");
                    status
                        .metadata_mut()
                        .insert("x-trailer", MetadataValue::from_static("t"));
                    Err::<Response<Msg>, _>(status)
                })
                .await
            }
            "/test.Echo/Sleep" => {
                let guard = DropGuard(self.dropped.clone());
                grpc.unary(call, |_req| async move {
                    let _guard = guard;
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(Msg::default()))
                })
                .await
            }
            "/test.Echo/Deadline" => {
                grpc.unary(call, |req| async move {
                    let left = req
                        .deadline()
                        .map(|d| d.saturating_duration_since(rt::now()));
                    Ok(Response::new(Msg {
                        text: format!("{}", left.map_or(0, |d| d.as_millis())),
                    }))
                })
                .await
            }
            _ => Status::unimplemented(format!("unknown method {}", call.path())),
        }
    }
}

/// A one-shot signal for shutting the server down.
#[derive(Clone, Default)]
struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

/// Starts a server of `echo`, returning its address, a shutdown trigger and
/// the serving task.
async fn start(
    echo: Echo,
    server: Server,
) -> (
    SocketAddr,
    Trigger,
    rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
) {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let trigger = Trigger::default();
    let mut server = server;
    let router = server.add_service(echo);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(trigger.clone().wait()),
    );
    (addr, trigger, serving)
}

fn framed(msg: &Msg) -> Bytes {
    let body = prost::Message::encode_to_vec(msg);
    let mut out = BytesMut::new();
    out.put_slice(&message_prefix(body.len()).unwrap());
    out.put_slice(&body);
    out.freeze()
}

struct Answer {
    status: u16,
    headers: HeaderMap,
    data: Bytes,
    trailers: Option<HeaderMap>,
}

impl Answer {
    /// The gRPC status: from the trailers, or the headers when the response
    /// is Trailers-Only.
    fn grpc(&self) -> &HeaderMap {
        self.trailers.as_ref().unwrap_or(&self.headers)
    }

    fn code(&self) -> Code {
        Status::from_header_map(self.grpc()).unwrap().code()
    }

    fn message(&self) -> Msg {
        assert!(self.data.len() >= 5, "no message in {:?}", self.data);
        prost::Message::decode(&self.data[5..]).unwrap()
    }
}

/// Opens an h2 connection to `addr` and drives it.
async fn connect(addr: SocketAddr) -> h2::client::SendRequest<Bytes> {
    let io = rt::TcpStream::connect(addr).await.unwrap();
    let (send, conn) = h2::client::handshake(io).await.unwrap();
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    send
}

fn request(path: &str, extra: &[(&str, &str)]) -> Request<()> {
    let mut req = Request::builder()
        .method("POST")
        .uri(format!("http://test{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    req.body(()).unwrap()
}

/// Sends one call with `body` and reads the whole answer.
async fn call(send: &mut h2::client::SendRequest<Bytes>, req: Request<()>, body: Bytes) -> Answer {
    let mut send = send.clone().ready().await.unwrap();
    let (response, mut stream) = send.send_request(req, false).unwrap();
    stream.send_data(body, true).unwrap();
    let response = response.await.unwrap();
    let (parts, mut body) = response.into_parts();
    let mut data = BytesMut::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.unwrap();
        let _ = body.flow_control().release_capacity(chunk.len());
        data.put(chunk);
    }
    let trailers = body.trailers().await.unwrap();
    Answer {
        status: parts.status.as_u16(),
        headers: parts.headers,
        data: data.freeze(),
        trailers,
    }
}

fn say(text: &str) -> Bytes {
    framed(&Msg { text: text.into() })
}

#[test]
fn unary_echo_with_metadata() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let mut h2 = connect(addr).await;
        let a = call(
            &mut h2,
            request("/test.Echo/Say", &[("x-echo", "hi")]),
            say("hello"),
        )
        .await;
        assert_eq!(a.status, 200);
        assert_eq!(a.headers["content-type"], "application/grpc");
        assert_eq!(a.headers["x-echo"], "hi");
        assert_eq!(a.message().text, "echo: hello");
        assert_eq!(a.code(), Code::Ok);
        // An OK status still names its (empty) message, as grpc-go sends it.
        assert_eq!(a.trailers.as_ref().unwrap()["grpc-message"], "");
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn handler_error_is_trailers_only_with_metadata() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let mut h2 = connect(addr).await;
        let a = call(&mut h2, request("/test.Echo/Fail", &[]), say("x")).await;
        assert!(a.trailers.is_none(), "Trailers-Only: one header block");
        assert!(a.data.is_empty());
        let status = Status::from_header_map(&a.headers).unwrap();
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), "no such thing: café 100%");
        // On the wire: spaces as they are; `%` and UTF-8 escaped.
        assert_eq!(a.headers["grpc-message"], "no such thing: caf%C3%A9 100%25");
        assert_eq!(a.headers["x-trailer"], "t");
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn unknown_service_and_method_are_unimplemented() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let mut h2 = connect(addr).await;
        let a = call(&mut h2, request("/test.Nope/Say", &[]), say("x")).await;
        assert_eq!(a.code(), Code::Unimplemented);
        assert!(a.trailers.is_none());
        let a = call(&mut h2, request("/test.Echo/Nope", &[]), say("x")).await;
        assert_eq!(a.code(), Code::Unimplemented);
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn bad_content_type_is_415() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let mut h2 = connect(addr).await;
        let mut req = request("/test.Echo/Say", &[]);
        req.headers_mut()
            .insert("content-type", "application/json".parse().unwrap());
        let a = call(&mut h2, req, say("x")).await;
        assert_eq!(a.status, 415);
        assert_eq!(a.code(), Code::InvalidArgument);
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// A malformed `grpc-timeout` (no unit, an unknown unit, more than eight
/// digits) refuses the call with HTTP 400 and INTERNAL, as grpc-go's server
/// was seen to. (gRPC C++ answers 200 with INTERNAL, and takes nine digits;
/// tonic ignores the header.)
#[test]
fn malformed_grpc_timeout_is_400() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let mut h2 = connect(addr).await;
        for value in ["100", "abc", "1x", "123456789S"] {
            let req = request("/test.Echo/Say", &[("grpc-timeout", value)]);
            let a = call(&mut h2, req, say("x")).await;
            assert_eq!(a.status, 400, "grpc-timeout {value:?}");
            assert_eq!(a.code(), Code::Internal, "grpc-timeout {value:?}");
            assert!(a.data.is_empty(), "grpc-timeout {value:?}: no message");
        }
        // The connection still serves.
        let a = call(&mut h2, request("/test.Echo/Say", &[]), say("x")).await;
        assert_eq!(a.code(), Code::Ok);
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn deadline_passes_and_drops_the_handler() {
    rt::test(|| async {
        let echo = Echo::default();
        let dropped = echo.dropped.clone();
        let (addr, stop, serving) = start(echo, Server::builder()).await;
        let mut h2 = connect(addr).await;
        let a = call(
            &mut h2,
            request("/test.Echo/Sleep", &[("grpc-timeout", "50m")]),
            say("x"),
        )
        .await;
        assert_eq!(a.code(), Code::DeadlineExceeded);
        assert!(dropped.0.get(), "the handler future is dropped");
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn server_timeout_caps_the_deadline() {
    rt::test(|| async {
        let server = Server::builder().timeout(Duration::from_secs(2));
        let (addr, stop, serving) = start(Echo::default(), server).await;
        let mut h2 = connect(addr).await;
        let a = call(
            &mut h2,
            request("/test.Echo/Deadline", &[("grpc-timeout", "100S")]),
            say("x"),
        )
        .await;
        let left: u64 = a.message().text.parse().unwrap();
        assert!(left <= 2000, "left {left} ms");
        let a = call(&mut h2, request("/test.Echo/Deadline", &[]), say("x")).await;
        let left: u64 = a.message().text.parse().unwrap();
        assert!((1..=2000).contains(&left), "left {left} ms");
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn client_reset_drops_the_handler() {
    rt::test(|| async {
        let echo = Echo::default();
        let dropped = echo.dropped.clone();
        let (addr, stop, serving) = start(echo, Server::builder()).await;
        let h2 = connect(addr).await;
        let mut send = h2.clone().ready().await.unwrap();
        let (_response, mut stream) = send
            .send_request(request("/test.Echo/Sleep", &[]), false)
            .unwrap();
        stream.send_data(say("x"), true).unwrap();
        rt::sleep(Duration::from_millis(100)).await;
        assert!(!dropped.0.get());
        stream.send_reset(h2::Reason::CANCEL);
        for _ in 0..100 {
            if dropped.0.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.0.get(), "a reset drops the handler future");
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn bad_request_bodies_fail_the_call() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let mut h2 = connect(addr).await;
        // Two messages to a unary method.
        let mut two = BytesMut::new();
        two.put(say("a"));
        two.put(say("b"));
        let a = call(&mut h2, request("/test.Echo/Say", &[]), two.freeze()).await;
        assert_eq!(a.code(), Code::Internal);
        // No message.
        let a = call(&mut h2, request("/test.Echo/Say", &[]), Bytes::new()).await;
        assert_eq!(a.code(), Code::Internal);
        // A message cut short.
        let a = call(
            &mut h2,
            request("/test.Echo/Say", &[]),
            say("abc").slice(..6),
        )
        .await;
        assert_eq!(a.code(), Code::Internal);
        // Over the 4 MiB default limit: only the prefix needs to arrive.
        let a = call(
            &mut h2,
            request("/test.Echo/Say", &[]),
            Bytes::copy_from_slice(&message_prefix(5 * 1024 * 1024).unwrap()),
        )
        .await;
        assert_eq!(a.code(), Code::ResourceExhausted);
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn graceful_shutdown_lets_calls_finish() {
    rt::test(|| async {
        let calls = Rc::new(Cell::new(0));
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(Counted(calls.clone()));
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let mut h2 = connect(addr).await;
        let a = call(&mut h2, request("/test.Echo/Say", &[]), say("before")).await;
        assert_eq!(a.code(), Code::Ok);
        stop.fire();
        // The server returns once the connection is closed by the client.
        drop(h2);
        serving.await.unwrap().unwrap();
        // It serves no more. Another process may have taken the freed port
        // (tests run in parallel), so the check is that a call there doesn't
        // reach this server, not that nothing listens (#192).
        let after = async {
            let io = rt::TcpStream::connect(addr).await.ok()?;
            let (send, conn) = h2::client::handshake(io).await.ok()?;
            rt::spawn(async move {
                let _ = conn.await;
            })
            .detach();
            let mut send = send.ready().await.ok()?;
            let (response, mut stream) = send
                .send_request(request("/test.Echo/Say", &[]), false)
                .ok()?;
            stream.send_data(say("after"), true).ok()?;
            response.await.ok()
        };
        let _ = rt::timeout(Duration::from_secs(5), after).await;
        assert_eq!(
            calls.get(),
            1,
            "a call after the shutdown reached the server"
        );
    });
}

/// Counts the calls it answers, each with an empty message.
struct Counted(Rc<Cell<usize>>);

impl NamedService for Counted {
    const NAME: &'static str = "test.Echo";
}

impl Service for Counted {
    async fn call(&self, call: Call) -> Status {
        self.0.set(self.0.get() + 1);
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async { Ok(Response::new(Msg::default())) })
            .await
    }
}

#[test]
fn many_concurrent_calls_on_one_connection() {
    rt::test(|| async {
        let (addr, stop, serving) = start(Echo::default(), Server::builder()).await;
        let h2 = connect(addr).await;
        let mut calls = Vec::new();
        for i in 0..50 {
            let mut h2 = h2.clone();
            calls.push(rt::spawn(async move {
                let a = call(&mut h2, request("/test.Echo/Say", &[]), say(&i.to_string())).await;
                assert_eq!(a.message().text, format!("echo: {i}"));
            }));
        }
        for c in calls {
            c.await.unwrap();
        }
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}
