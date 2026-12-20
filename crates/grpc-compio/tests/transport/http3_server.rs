//! The server over HTTP/3, with a raw h3 client. On compio and on compio-sim.

use crate::certs;
use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use common::{Trigger, framed};
use compio::quic::h3;
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Response, Status};
use http::{HeaderMap, Request};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

#[derive(Clone, Default)]
struct Echo {
    /// The `Sleep` calls that reached their handler.
    sleeping: std::rc::Rc<std::cell::Cell<u32>>,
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
                    let tag = req.metadata().get("x-tag").cloned();
                    let mut resp = Response::new(Msg {
                        text: format!("echo: {}", req.into_inner().text),
                    });
                    if let Some(tag) = tag {
                        resp.metadata_mut().insert("x-tag", tag);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Echo/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Msg>, _>(Status::not_found("no such thing"))
                })
                .await
            }
            "/test.Echo/Sleep" => {
                let sleeping = self.sleeping.clone();
                grpc.unary(call, |_req| async move {
                    sleeping.set(sleeping.get() + 1);
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(Msg::default()))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

struct Running {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

async fn start() -> (Running, rustls::ClientConfig) {
    let pki = certs::Pki::new();
    let client_tls = pki.rustls_client();
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let stop = Trigger::default();
    let router = Server::builder()
        .tls_config(pki.server())
        .unwrap()
        .add_service(Echo::default());
    let serving = rt::spawn(router.serve_http3_with_socket(socket, stop.clone().wait()));
    (
        Running {
            addr,
            stop,
            serving,
        },
        client_tls,
    )
}

type SendRequest = h3::client::SendRequest<h3::OpenStreams, Bytes>;

async fn connect(
    addr: SocketAddr,
    tls: rustls::ClientConfig,
) -> (compio::quic::Endpoint, SendRequest) {
    let endpoint = compio::quic::ClientBuilder::new_with_rustls_client_config(tls)
        .with_alpn_protocols(&["h3"])
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let conn = endpoint
        .connect(addr, "localhost", None)
        .unwrap()
        .await
        .unwrap();
    let (mut driver, send) = h3::client::new(conn).await.unwrap();
    compio::runtime::spawn(async move {
        let _ = driver.wait_idle().await;
    })
    .detach();
    (endpoint, send)
}

struct Answer {
    status: u16,
    headers: HeaderMap,
    data: Bytes,
    trailers: Option<HeaderMap>,
}

impl Answer {
    fn grpc(&self) -> &HeaderMap {
        self.trailers.as_ref().unwrap_or(&self.headers)
    }

    fn code(&self) -> Code {
        Status::from_header_map(self.grpc()).unwrap().code()
    }

    fn text(&self) -> String {
        <Msg as prost::Message>::decode(self.data.slice(5..))
            .unwrap()
            .text
    }
}

fn request(addr: SocketAddr, path: &str, extra: &[(&str, &str)]) -> Request<()> {
    let mut req = Request::builder()
        .method("POST")
        .uri(format!("https://localhost:{}{path}", addr.port()))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    req.body(()).unwrap()
}

async fn call(send: &mut SendRequest, req: Request<()>, body: Bytes) -> Answer {
    let mut stream = send.send_request(req).await.unwrap();
    stream.send_data(body).await.unwrap();
    stream.finish().await.unwrap();
    let response = stream.recv_response().await.unwrap();
    let mut data = BytesMut::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        data.put(chunk.copy_to_bytes(chunk.remaining()));
    }
    let trailers = stream.recv_trailers().await.unwrap();
    Answer {
        status: response.status().as_u16(),
        headers: response.headers().clone(),
        data: data.freeze(),
        trailers,
    }
}

fn say(text: &str) -> Bytes {
    framed(&prost::Message::encode_to_vec(&Msg { text: text.into() }))
}

#[test]
fn unary_with_metadata() {
    rt::test(|| async {
        let (server, tls) = start().await;
        let (_endpoint, mut send) = connect(server.addr, tls).await;
        let req = request(server.addr, "/test.Echo/Say", &[("x-tag", "abc")]);
        let answer = call(&mut send, req, say("hi")).await;
        assert_eq!(answer.status, 200);
        assert_eq!(answer.headers.get("x-tag").unwrap(), "abc");
        assert_eq!(answer.text(), "echo: hi");
        assert_eq!(answer.code(), Code::Ok);
        assert!(answer.trailers.is_some());
        drop(send);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn errors_are_trailers_only() {
    rt::test(|| async {
        let (server, tls) = start().await;
        let (_endpoint, mut send) = connect(server.addr, tls).await;
        let answer = call(
            &mut send,
            request(server.addr, "/test.Echo/Fail", &[]),
            say(""),
        )
        .await;
        assert!(answer.trailers.is_none());
        assert_eq!(answer.code(), Code::NotFound);
        let answer = call(
            &mut send,
            request(server.addr, "/test.Other/X", &[]),
            say(""),
        )
        .await;
        assert_eq!(answer.code(), Code::Unimplemented);
        let mut req = request(server.addr, "/test.Echo/Say", &[]);
        req.headers_mut()
            .insert("content-type", "text/plain".parse().unwrap());
        let answer = call(&mut send, req, say("")).await;
        assert_eq!(answer.status, 415);
        drop(send);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// A request that isn't gRPC is refused at once over HTTP/3: only HTTP/2
/// pauses before refusing a malformed request, as gRPC C++'s tarpit is
/// chttp2's alone.
#[test]
fn a_refusal_is_immediate() {
    rt::test(|| async {
        let (server, tls) = start().await;
        let (_endpoint, mut send) = connect(server.addr, tls).await;
        // A first call sets the connection up, so only the refusal is timed.
        let answer = call(
            &mut send,
            request(server.addr, "/test.Echo/Say", &[]),
            say(""),
        )
        .await;
        assert_eq!(answer.code(), Code::Ok);
        let mut req = request(server.addr, "/test.Echo/Say", &[]);
        req.headers_mut()
            .insert("content-type", "text/plain".parse().unwrap());
        let sent = rt::now();
        let answer = call(&mut send, req, say("")).await;
        assert_eq!(answer.status, 415);
        // Under the tarpit's shortest pause (100 ms).
        assert!(
            rt::now() - sent < Duration::from_millis(100),
            "{:?}",
            rt::now() - sent
        );
        drop(send);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn deadline_from_grpc_timeout() {
    rt::test(|| async {
        let (server, tls) = start().await;
        let (_endpoint, mut send) = connect(server.addr, tls).await;
        let req = request(server.addr, "/test.Echo/Sleep", &[("grpc-timeout", "50m")]);
        let answer = call(&mut send, req, say("")).await;
        assert_eq!(answer.code(), Code::DeadlineExceeded);
        drop(send);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// A unary request whose message fails to decode ends the call at once with
/// INTERNAL, while the client still holds the request open (as grpc-go,
/// gRPC C++ and tonic do over HTTP/2).
#[test]
fn a_unary_request_that_fails_to_decode_ends_the_call_at_once() {
    rt::test(|| async {
        let (server, tls) = start().await;
        let (_endpoint, mut send) = connect(server.addr, tls).await;
        let req = request(server.addr, "/test.Echo/Say", &[]);
        let mut stream = send.send_request(req).await.unwrap();
        // A string field whose length runs past the end of the message.
        stream.send_data(framed(&[0x0a, 0x7f, 0x01])).await.unwrap();
        let answer = rt::timeout(Duration::from_secs(3), async {
            let response = stream.recv_response().await.unwrap();
            while stream.recv_data().await.unwrap().is_some() {}
            let trailers = stream.recv_trailers().await.unwrap();
            trailers.unwrap_or_else(|| response.headers().clone())
        })
        .await
        .expect("the call should end without waiting for the end of the request");
        let status = Status::from_header_map(&answer).unwrap();
        assert_eq!(status.code(), Code::Internal, "{status:?}");
        drop(stream);
        drop(send);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// Over HTTP/3 alone: a call still running when the shutdown's grace
/// passes is reset, and the server returns soon after.
#[test]
fn the_shutdown_grace_cancels_calls_still_running() {
    rt::test(|| async {
        let grace = Duration::from_millis(200);
        let echo = Echo::default();
        let pki = certs::Pki::new();
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let stop = Trigger::default();
        let router = Server::builder()
            .shutdown_grace(grace)
            .tls_config(pki.server())
            .unwrap()
            .add_service(echo.clone());
        let serving = rt::spawn(router.serve_http3_with_socket(socket, stop.clone().wait()));
        let (_endpoint, mut send) = connect(addr, pki.rustls_client()).await;
        let req = request(addr, "/test.Echo/Sleep", &[("grpc-timeout", "30S")]);
        let mut stream = send.send_request(req).await.unwrap();
        stream.send_data(say("")).await.unwrap();
        stream.finish().await.unwrap();
        // The call is in its handler.
        while echo.sleeping.get() == 0 {
            rt::sleep(Duration::from_millis(1)).await;
        }
        let start = rt::now();
        stop.fire();
        let reset = rt::timeout(Duration::from_secs(30), stream.recv_response())
            .await
            .expect("the call ends");
        assert!(reset.is_err(), "the stream is reset: {reset:?}");
        rt::timeout(Duration::from_secs(30), serving)
            .await
            .expect("the server returns")
            .unwrap()
            .unwrap();
        let took = rt::now() - start;
        assert!(took >= grace, "{took:?}");
        // Nowhere near the call's hour; slack for a loaded machine.
        assert!(took < grace + Duration::from_secs(10), "{took:?}");
    });
}
