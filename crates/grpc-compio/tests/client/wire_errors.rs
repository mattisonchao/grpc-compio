//! What a call fails with when the server's response is not a well-formed
//! gRPC response: an HTTP error status, no or a bad `grpc-status`, a
//! content type that isn't gRPC's, or a stream reset. A raw h2 server
//! answers each call as its method name says.
//!
//! The expected codes are gRPC's HTTP-to-gRPC status mapping
//! (`doc/http-grpc-status-mapping.md`) and the RST_STREAM table of
//! PROTOCOL-HTTP2.md. gRPC C++, grpc-go and tonic were seen to give the same
//! codes, except where a test says otherwise.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::{Code, Request, Status, rt};

use crate::common;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "vec", tag = "1")]
    body: Vec<u8>,
}

type Codec = ProstCodec<Msg, Msg>;

/// How the server answers a call to `/test.Wire/<method>`:
///
/// - `http-<code>`: that HTTP status alone, ending the stream;
/// - `http-<code>-grpc-<n>`: that HTTP status with `grpc-status: n`
///   (Trailers-Only);
/// - `trailers-only-no-status`: 200 and gRPC's content type, ending the
///   stream with no `grpc-status`;
/// - `no-status`: a message, then trailers without `grpc-status`;
/// - `message-only`, `trailers-message-only`: `grpc-message: why` with no
///   `grpc-status`, as Trailers-Only or in trailers after a message;
/// - `content-type-none`, `content-type-html`: a message and an OK status,
///   under no content type or `text/html`;
/// - `status-<v>`: Trailers-Only with `grpc-status: <v>` and
///   `grpc-message: why`; `trailers-status-<v>` the same in trailers after a
///   message;
/// - `reset-<n>`: RST_STREAM with error code n.
/// - `encoding-snappy`: a message and an OK status, in an encoding the
///   client didn't accept;
/// - `no-message`: headers and an OK status, with no message;
/// - `undecodable`: a message that fails to decode, and an OK status;
/// - `headers-http-503-grpc-0`: HTTP 503 with `grpc-status: 0` in headers
///   that don't end the stream, a message, then trailers with
///   `grpc-status: 5`.
fn answer(method: &str, respond: &mut h2::server::SendResponse<Bytes>) {
    let head = |status: u16, headers: &[(&str, &str)]| {
        let mut response = http::Response::builder().status(status);
        for (name, value) in headers {
            response = response.header(*name, *value);
        }
        response.body(()).unwrap()
    };
    const GRPC: (&str, &str) = ("content-type", "application/grpc");
    let ok_trailers = || {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        trailers
    };
    if let Some(code) = method.strip_prefix("reset-") {
        respond.send_reset(h2::Reason::from(code.parse::<u32>().unwrap()));
        return;
    }
    if let Some(rest) = method.strip_prefix("http-") {
        let (status, grpc_status) = match rest.split_once("-grpc-") {
            Some((status, code)) => (status, Some(code)),
            None => (rest, None),
        };
        let status: u16 = status.parse().unwrap();
        let response = match grpc_status {
            Some(code) => head(status, &[GRPC, ("grpc-status", code)]),
            None => head(status, &[]),
        };
        let _ = respond.send_response(response, true);
        return;
    }
    if let Some(value) = method.strip_prefix("status-") {
        let headers = [GRPC, ("grpc-status", value), ("grpc-message", "why")];
        let _ = respond.send_response(head(200, &headers), true);
        return;
    }
    if let Some(value) = method.strip_prefix("trailers-status-") {
        let mut send = respond.send_response(head(200, &[GRPC]), false).unwrap();
        let _ = send.send_data(common::framed(&[]), false);
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", value.parse().unwrap());
        trailers.insert("grpc-message", "why".parse().unwrap());
        let _ = send.send_trailers(trailers);
        return;
    }
    match method {
        "encoding-snappy" => {
            let headers = [GRPC, ("grpc-encoding", "snappy")];
            let mut send = respond.send_response(head(200, &headers), false).unwrap();
            let _ = send.send_data(common::framed(&[]), false);
            let _ = send.send_trailers(ok_trailers());
        }
        "no-message" => {
            let mut send = respond.send_response(head(200, &[GRPC]), false).unwrap();
            let _ = send.send_trailers(ok_trailers());
        }
        "undecodable" => {
            let mut send = respond.send_response(head(200, &[GRPC]), false).unwrap();
            let _ = send.send_data(common::framed(&[0xff, 0xff]), false);
            let _ = send.send_trailers(ok_trailers());
        }
        "headers-http-503-grpc-0" => {
            let headers = [GRPC, ("grpc-status", "0")];
            let mut send = respond.send_response(head(503, &headers), false).unwrap();
            let _ = send.send_data(common::framed(&[]), false);
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", "5".parse().unwrap());
            let _ = send.send_trailers(trailers);
        }
        "trailers-only-no-status" => {
            let _ = respond.send_response(head(200, &[GRPC]), true);
        }
        "no-status" | "trailers-message-only" => {
            let mut send = respond.send_response(head(200, &[GRPC]), false).unwrap();
            let _ = send.send_data(common::framed(&[]), false);
            let mut trailers = http::HeaderMap::new();
            trailers.insert("x-other", "1".parse().unwrap());
            if method == "trailers-message-only" {
                trailers.insert("grpc-message", "why".parse().unwrap());
            }
            let _ = send.send_trailers(trailers);
        }
        "message-only" => {
            let headers = [GRPC, ("grpc-message", "why")];
            let _ = respond.send_response(head(200, &headers), true);
        }
        "content-type-none" | "content-type-html" => {
            let headers: &[(&str, &str)] = if method == "content-type-html" {
                &[("content-type", "text/html")]
            } else {
                &[]
            };
            let mut send = respond.send_response(head(200, headers), false).unwrap();
            let _ = send.send_data(common::framed(&[]), false);
            let _ = send.send_trailers(ok_trailers());
        }
        other => panic!("no answer for {other}"),
    }
}

/// A server that answers each call as [`answer`] says.
async fn serve() -> std::net::SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    let path = request.uri().path();
                    let method = path.strip_prefix("/test.Wire/").unwrap_or(path).to_owned();
                    answer(&method, &mut respond);
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

fn client(addr: std::net::SocketAddr) -> Client<grpc_compio::client::Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

/// Calls `/test.Wire/<method>` and returns how it failed.
async fn fails(c: &Client<grpc_compio::client::Channel>, method: &str) -> Status {
    let mut request = Request::new(Msg::default());
    request.set_timeout(Duration::from_secs(5));
    let result = c
        .unary(request, &format!("/test.Wire/{method}"), Codec::default())
        .await;
    match result {
        Ok(_) => panic!("{method}: the call succeeded"),
        Err(status) => status,
    }
}

/// An HTTP status with no `grpc-status` maps as gRPC's table says: 400
/// INTERNAL, 401 UNAUTHENTICATED, 403 PERMISSION_DENIED, 404 UNIMPLEMENTED,
/// 429, 502, 503 and 504 UNAVAILABLE, anything else UNKNOWN.
#[test]
fn an_http_status_without_grpc_status_maps_to_a_code() {
    rt::test(|| async {
        let c = client(serve().await);
        let table = [
            (400, Code::Internal),
            (401, Code::Unauthenticated),
            (403, Code::PermissionDenied),
            (404, Code::Unimplemented),
            (429, Code::Unavailable),
            (500, Code::Unknown),
            (502, Code::Unavailable),
            (503, Code::Unavailable),
            (504, Code::Unavailable),
            (418, Code::Unknown),
        ];
        for (http, code) in table {
            let status = fails(&c, &format!("http-{http}")).await;
            assert_eq!(status.code(), code, "HTTP {http}: {status:?}");
            assert!(
                status.message().contains(&http.to_string()),
                "HTTP {http}: the message names the HTTP status: {status:?}"
            );
        }
        c.inner().close();
    });
}

/// A `grpc-status` wins over the HTTP status it comes with, Trailers-Only
/// or not.
#[test]
fn grpc_status_wins_over_the_http_status() {
    rt::test(|| async {
        let c = client(serve().await);
        let status = fails(&c, "http-503-grpc-5").await;
        assert_eq!(status.code(), Code::NotFound, "{status:?}");
        let status = fails(&c, "http-404-grpc-8").await;
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        // Also in headers that don't end the stream, as gRPC C++'s
        // CheckServerMetadata (http_client_filter.cc:59-74) drops `:status`
        // whenever `grpc-status` is there: the call goes on, and its
        // trailers give the status.
        let status = fails(&c, "headers-http-503-grpc-0").await;
        assert_eq!(status.code(), Code::NotFound, "{status:?}");
        c.inner().close();
    });
}

/// A response that ends without a `grpc-status`, in its trailers or as
/// Trailers-Only, fails the call with UNKNOWN, as gRPC C++, grpc-go and
/// tonic were seen to do.
#[test]
fn a_response_without_grpc_status_is_unknown() {
    rt::test(|| async {
        let c = client(serve().await);
        for method in ["trailers-only-no-status", "no-status"] {
            let status = fails(&c, method).await;
            assert_eq!(status.code(), Code::Unknown, "{method}: {status:?}");
        }
        c.inner().close();
    });
}

/// A `grpc-message` without a `grpc-status` doesn't make a status: the
/// call fails with UNKNOWN and grpc-compio's own message, as gRPC C++ ("No
/// status received") and tonic were seen to do. (grpc-go keeps the peer's
/// message.)
#[test]
fn a_grpc_message_without_grpc_status_is_unknown_with_its_own_message() {
    rt::test(|| async {
        let c = client(serve().await);
        for method in ["message-only", "trailers-message-only"] {
            let status = fails(&c, method).await;
            assert_eq!(status.code(), Code::Unknown, "{method}: {status:?}");
            assert!(
                status.message().contains("without a grpc-status"),
                "{method}: {status:?}"
            );
        }
        c.inner().close();
    });
}

/// A 200 response whose content type isn't gRPC's fails the call with
/// UNKNOWN, as grpc-go does. (gRPC C++ and tonic were seen to read it
/// anyway.)
#[test]
fn a_response_content_type_not_grpcs_is_unknown() {
    rt::test(|| async {
        let c = client(serve().await);
        for method in ["content-type-none", "content-type-html"] {
            let status = fails(&c, method).await;
            assert_eq!(status.code(), Code::Unknown, "{method}: {status:?}");
        }
        c.inner().close();
    });
}

/// `grpc-status` is read as gRPC C++ 1.86.1 was seen to read it. A number
/// gRPC doesn't define is UNKNOWN with the peer's message; a number with
/// leading zeros or a `+` is that code; a value that isn't a number, is
/// negative or is 2147483647 or more is INTERNAL with a message of
/// grpc-compio's own. (tonic gives UNKNOWN with the peer's message for all
/// but the plain codes; grpc-go UNKNOWN for a non-number, and numbers
/// outside the defined codes as they are.)
///
/// INTERNAL, not UNKNOWN, follows gRPC C++ end to end (grpc/grpc at
/// 9e14164): src/core/call/metadata_batch.h:477-492 reports the value as a
/// parse error, src/core/ext/transport/chttp2/transport/hpack_parser.cc:1044-1052
/// makes that a stream error, hpack_parse_result.cc:123-128 an
/// `absl::InternalError`, and parsing.cc:1021-1027 cancels the call with it.
#[test]
fn an_unknown_grpc_status_is_unknown_and_an_unparseable_one_internal() {
    rt::test(|| async {
        let c = client(serve().await);
        let table = [
            ("17", Code::Unknown),
            ("01", Code::Cancelled),
            ("007", Code::PermissionDenied),
            ("+1", Code::Cancelled),
            ("abc", Code::Internal),
            ("", Code::Internal),
            ("-1", Code::Internal),
            ("2147483647", Code::Internal),
        ];
        for (value, code) in table {
            for method in [
                format!("status-{value}"),
                format!("trailers-status-{value}"),
            ] {
                let status = fails(&c, &method).await;
                assert_eq!(status.code(), code, "{method}: {status:?}");
                if code == Code::Internal {
                    assert!(
                        status.message().contains("is not a valid status code"),
                        "{method}: {status:?}"
                    );
                } else {
                    assert_eq!(status.message(), "why", "{method}: {status:?}");
                }
            }
        }
        c.inner().close();
    });
}

/// A stream reset before the response maps as PROTOCOL-HTTP2.md's table
/// says. (REFUSED_STREAM is retried; see `client_events`.)
#[test]
fn a_reset_stream_maps_to_a_code() {
    rt::test(|| async {
        let c = client(serve().await);
        let table = [
            (h2::Reason::NO_ERROR, Code::Internal),
            (h2::Reason::PROTOCOL_ERROR, Code::Internal),
            (h2::Reason::INTERNAL_ERROR, Code::Internal),
            // grpc-go was seen to give RESOURCE_EXHAUSTED.
            (h2::Reason::FLOW_CONTROL_ERROR, Code::Internal),
            (h2::Reason::CANCEL, Code::Cancelled),
            (h2::Reason::ENHANCE_YOUR_CALM, Code::ResourceExhausted),
            (h2::Reason::INADEQUATE_SECURITY, Code::PermissionDenied),
            // tonic was seen to give UNKNOWN.
            (h2::Reason::HTTP_1_1_REQUIRED, Code::Internal),
        ];
        for (reason, code) in table {
            let status = fails(&c, &format!("reset-{}", u32::from(reason))).await;
            assert_eq!(status.code(), code, "{reason:?}: {status:?}");
        }
        c.inner().close();
    });
}

/// A server that takes each connection's first call, then sends GOAWAY
/// (NO_ERROR, naming that call as processed) and closes the connection
/// without answering it.
async fn go_away_after_the_first_call(calls: Rc<Cell<usize>>) -> std::net::SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            let calls = calls.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                let Some(Ok((_request, respond))) = conn.accept().await else {
                    return;
                };
                calls.set(calls.get() + 1);
                conn.abrupt_shutdown(h2::Reason::NO_ERROR);
                // Drives the connection until the GOAWAY is out and it
                // closes; the call is never answered.
                while let Some(Ok(_)) = conn.accept().await {}
                drop(respond);
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// A call the server took and then dropped with its connection (GOAWAY,
/// then close) fails with UNAVAILABLE, and is not retried: the server may
/// have run it.
#[test]
fn a_call_lost_to_goaway_is_unavailable() {
    rt::test(|| async {
        let calls = Rc::new(Cell::new(0));
        let c = client(go_away_after_the_first_call(calls.clone()).await);
        let status = fails(&c, "unary").await;
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(calls.get(), 1, "the call was not sent again");
        c.inner().close();
    });
}
/// What [`record_streams`] saw: the `grpc-timeout` of each stream.
type Streams = Rc<RefCell<Vec<Option<String>>>>;

/// A server that records each stream it gets and answers it OK, with an
/// empty message.
async fn record_streams(streams: Streams) -> std::net::SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            let streams = streams.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    let timeout = request.headers().get("grpc-timeout");
                    let timeout = timeout.map(|v| v.to_str().unwrap().to_owned());
                    streams.borrow_mut().push(timeout);
                    let response = http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    // The client may have reset the stream already.
                    let Ok(mut send) = respond.send_response(response, false) else {
                        continue;
                    };
                    let _ = send.send_data(common::framed(&[]), false);
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert("grpc-status", "0".parse().unwrap());
                    let _ = send.send_trailers(trailers);
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// A call whose deadline has passed before it starts fails with
/// DEADLINE_EXCEEDED and sends nothing, even on a ready connection.
#[test]
fn a_passed_deadline_sends_no_stream() {
    rt::test(|| async {
        let streams = Streams::default();
        let c = client(record_streams(streams.clone()).await);
        let call = |timeout: Duration| {
            let mut request = Request::new(Msg::default());
            request.set_timeout(timeout);
            c.unary(request, "/test.Wire/ok", Codec::default())
        };
        call(Duration::from_secs(5)).await.unwrap();
        assert_eq!(streams.borrow().len(), 1);
        let status = call(Duration::ZERO).await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            streams.borrow().len(),
            1,
            "no stream for the expired call: {streams:?}"
        );
        c.inner().close();
    });
}

/// A hook that records the status each call ends with, and turns any error
/// into DATA_LOSS: a change the caller must get.
struct Rewrite(Rc<RefCell<Vec<Code>>>);

impl grpc_compio::service::CallHook for Rewrite {
    fn on_end(&self, status: &mut Status) {
        self.0.borrow_mut().push(status.code());
        if status.code() != Code::Ok {
            *status = Status::data_loss("rewritten by the hook");
        }
    }
}

struct Rewriting(Rc<RefCell<Vec<Code>>>);

impl grpc_compio::service::ClientInterceptor for Rewriting {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: grpc_compio::service::ClientNext<'_>,
    ) -> Result<grpc_compio::client::ClientStream, Status> {
        let stream = next.run(path, request).await?;
        stream.hook(Rewrite(self.0.clone()));
        Ok(stream)
    }
}

/// Whatever fails a call on the client's side (a response encoding it
/// didn't accept, a unary response with no message, a message that fails
/// to decode), the call's hooks see that error, and the caller gets the
/// status they leave: the hooks, the span, metrics and load reports record
/// the status the caller sees.
#[test]
fn hooks_see_and_set_the_status_the_caller_gets() {
    rt::test(|| async {
        let addr = serve().await;
        let ends = Rc::new(RefCell::new(Vec::new()));
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let c = Client::new(endpoint.connect_lazy().interceptor(Rewriting(ends.clone())));
        for method in [
            "status-13",
            "status-0",
            "encoding-snappy",
            "no-message",
            "undecodable",
        ] {
            let mut request = Request::new(Msg::default());
            request.set_timeout(Duration::from_secs(5));
            let got = c
                .unary(request, &format!("/test.Wire/{method}"), Codec::default())
                .await
                .unwrap_err();
            assert_eq!(got.code(), Code::DataLoss, "{method}: {got:?}");
            assert_eq!(*ends.borrow(), [Code::Internal], "{method}");
            ends.borrow_mut().clear();
        }
        c.inner().close();
    });
}
