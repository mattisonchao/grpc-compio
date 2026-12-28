//! grpc-web end to end: a grpc-web client of our own, over HTTP/1.1 (raw bytes
//! on a socket) and over HTTP/2 (h2), against a real server with
//! [`GrpcWebLayer`]. Unary and server-streaming calls, binary and text, errors,
//! CORS, keep-alive and pipelining.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Request, Response, Status, rt};
use grpc_compio_web::{Cors, GrpcWebLayer};
use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[path = "grpc_web/connections.rs"]
mod connections;
#[path = "grpc_web/http1.rs"]
mod http1;
#[path = "grpc_web/routed.rs"]
mod routed;
#[path = "grpc_web/transports.rs"]
mod transports;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

thread_local! {
    /// How many `Watched` calls ended.
    static ENDED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many messages `Tally` produced.
    static PRODUCED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts a `Watched` call's end in `ENDED`.
struct Ended;

impl Drop for Ended {
    fn drop(&mut self) {
        ENDED.with(|ended| ended.set(ended.get() + 1));
    }
}

/// `Echo` echoes; `Authority` echoes with the call's authority in
/// `x-authority`; `Slow` echoes after 300 ms; `Late` reads its request
/// only after 300 ms; `Count` streams
/// `0..value`; `Fail` fails at once, unread; `FailLate` sends one message,
/// then fails; `Watched` holds its call for a minute, `Tally` streams as
/// `Count` does, both counting for the tests.
struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Echo/Echo" => {
                grpc.unary(call, |req: Request<Num>| async move {
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/Count" => {
                grpc.server_streaming(call, |req: Request<Num>| async move {
                    let n = req.into_inner().value;
                    let items = (0..n).map(|value| Ok(Num { value }));
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Echo/Authority" => {
                // The call's authority in an `x-authority` header.
                grpc.unary(call, |req: Request<Num>| async move {
                    let authority = req.authority().map(ToString::to_string);
                    let value = authority.unwrap_or_default().parse();
                    let mut response = Response::new(req.into_inner());
                    response
                        .metadata_mut()
                        .insert("x-authority", value.expect("a header value"));
                    Ok(response)
                })
                .await
            }
            "/test.Echo/Late" => {
                // Reads nothing for a while.
                rt::sleep(Duration::from_millis(300)).await;
                grpc.unary(call, |req: Request<Num>| async move {
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/Slow" => {
                grpc.unary(call, |req: Request<Num>| async move {
                    rt::sleep(Duration::from_millis(300)).await;
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/Watched" => {
                // Holds the call; `ENDED` counts its end.
                let _ended = Ended;
                grpc.unary(call, |req: Request<Num>| async move {
                    rt::sleep(Duration::from_secs(60)).await;
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Echo/Tally" => {
                // As `Count`, and `PRODUCED` counts what it produced.
                grpc.server_streaming(call, |req: Request<Num>| async move {
                    let n = req.into_inner().value;
                    let items = (0..n).map(|value| {
                        PRODUCED.with(|produced| produced.set(produced.get() + 1));
                        Ok(Num { value })
                    });
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Echo/FailLate" => {
                grpc.server_streaming(call, |_req: Request<Num>| async move {
                    let items = [Ok(Num { value: 7 }), Err(Status::aborted("late"))];
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            _ => Status::not_found("nope"),
        }
    }
}

#[derive(Clone, Default)]
struct Stop(Rc<RefCell<(bool, Option<Waker>)>>);

impl Stop {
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

struct Running {
    addr: SocketAddr,
    stop: Stop,
}

async fn start(mut server: Server) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Stop::default();
    let router = server.add_service(Echo);
    rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    )
    .detach();
    Running { addr, stop }
}

async fn start_web() -> Running {
    start(
        Server::builder()
            .accept_http1(true)
            .http_adapter(GrpcWebLayer::new()),
    )
    .await
}

/// A grpc-web request body: one message, framed, base64 for `text`.
fn web_body(value: i64, text: bool) -> Vec<u8> {
    let message = Num { value }.encode_to_vec();
    let mut framed = vec![0u8];
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(&message);
    if text {
        STANDARD.encode(framed).into_bytes()
    } else {
        framed
    }
}

/// A grpc-web response body, split into its messages and trailers.
#[derive(Debug, Default)]
struct WebResponse {
    messages: Vec<i64>,
    trailers: Vec<(String, String)>,
}

impl WebResponse {
    fn trailer(&self, name: &str) -> Option<&str> {
        self.trailers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// Splits a grpc-web response body (decoded from base64 first for `text`,
/// in its padded pieces).
fn parse_web(body: &[u8], text: bool) -> WebResponse {
    let mut bytes = if text {
        let mut decoded = Vec::new();
        let mut start = 0;
        for end in (4..=body.len()).step_by(4) {
            if body[end - 1] == b'=' || end == body.len() {
                decoded.extend(STANDARD.decode(&body[start..end]).unwrap());
                start = end;
            }
        }
        Bytes::from(decoded)
    } else {
        Bytes::copy_from_slice(body)
    };
    let mut response = WebResponse::default();
    while bytes.has_remaining() {
        let flag = bytes.get_u8();
        let len = bytes.get_u32() as usize;
        let frame = bytes.split_to(len);
        if flag & 0x80 != 0 {
            for line in std::str::from_utf8(&frame).unwrap().split("\r\n") {
                if let Some((name, value)) = line.split_once(':') {
                    response
                        .trailers
                        .push((name.trim().to_owned(), value.trim().to_owned()));
                }
            }
        } else {
            response.messages.push(Num::decode(frame).unwrap().value);
        }
    }
    response
}

/// One HTTP/1.1 response as read off the wire.
#[derive(Debug)]
struct H1Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl H1Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// A raw HTTP/1.1 connection.
struct H1<I = rt::TcpStream> {
    io: I,
    buf: BytesMut,
}

impl H1 {
    async fn connect(addr: SocketAddr) -> Self {
        H1::over(rt::TcpStream::connect(addr).await.unwrap())
    }
}

impl<I: AsyncRead + AsyncWrite + Unpin> H1<I> {
    fn over(io: I) -> Self {
        H1 {
            io,
            buf: BytesMut::new(),
        }
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.io.write_all(bytes).await.unwrap();
        self.io.flush().await.unwrap();
    }

    /// Reads more; false at the end of the connection.
    async fn fill(&mut self) -> bool {
        let mut chunk = [0u8; 4096];
        let n = self.io.read(&mut chunk).await.unwrap_or(0);
        self.buf.extend_from_slice(&chunk[..n]);
        n > 0
    }

    async fn line(&mut self) -> String {
        loop {
            if let Some(end) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let line = self.buf.split_to(end + 2);
                return String::from_utf8(line[..end].to_vec()).unwrap();
            }
            assert!(
                self.fill().await,
                "connection ended mid-line, after {:?}",
                String::from_utf8_lossy(&self.buf[..self.buf.len().min(200)])
            );
        }
    }

    async fn exact(&mut self, n: usize) -> Vec<u8> {
        while self.buf.len() < n {
            assert!(self.fill().await, "connection ended mid-body");
        }
        self.buf.split_to(n).to_vec()
    }

    /// Reads one response: head, then a chunked or empty body.
    async fn response(&mut self) -> H1Response {
        let status_line = self.line().await;
        let status = status_line
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("a status line");
        let mut headers = Vec::new();
        loop {
            let line = self.line().await;
            if line.is_empty() {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.push((name.trim().to_owned(), value.trim().to_owned()));
        }
        let mut response = H1Response {
            status,
            headers,
            body: Vec::new(),
        };
        if response.header("transfer-encoding") == Some("chunked") {
            loop {
                let size = usize::from_str_radix(&self.line().await, 16).unwrap();
                if size == 0 {
                    // No trailer fields from this server.
                    assert_eq!(self.line().await, "");
                    break;
                }
                response.body.extend(self.exact(size).await);
                assert_eq!(self.line().await, "");
            }
        } else if let Some(length) = response.header("content-length") {
            let length = length.parse().unwrap();
            response.body = self.exact(length).await;
        }
        response
    }

    /// Whether the server closed the connection (nothing more to read).
    async fn closed(&mut self) -> bool {
        self.buf.is_empty() && !self.fill().await
    }
}

/// A grpc-web POST of `body` to `path`, with `content_type`.
fn web_request(path: &str, content_type: &str, body: &[u8], extra: &str) -> Vec<u8> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: {content_type}\r\nX-Grpc-Web: 1\r\nContent-Length: {}\r\n{extra}\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    request
}

/// The head of a grpc-web POST whose body (of `length` bytes) follows
/// separately.
fn web_head(path: &str, length: usize, extra: &str) -> Vec<u8> {
    format!(
        "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: application/grpc-web\r\nContent-Length: {length}\r\n{extra}\r\n"
    )
    .into_bytes()
}
