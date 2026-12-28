//! The authority the client named, from `:authority` or else `host`:
//! `Request::authority` in every kind of call, `Call::authority` in a server
//! interceptor and `RequestHead::authority` in an authenticator. Over HTTP/2
//! here; HTTP/3 and grpc-web over HTTP/1.1 have their own tests.

use crate::common;

use futures_util::StreamExt;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, RequestHead, Server, Service};
use grpc_compio::service::InterceptedService;
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// `request`'s authority as a message, empty when it has none.
fn authority_of<T>(request: &Request<T>) -> Msg {
    let authority = request.authority().map(ToString::to_string);
    Msg {
        text: authority.unwrap_or_default(),
    }
}

/// Answers each kind of call with the authority its `Request` reports; a
/// unary call also with what `Call::authority` read, in `x-call-authority`.
struct Authorities;

impl NamedService for Authorities {
    const NAME: &'static str = "test.Authorities";
}

impl Service for Authorities {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Authorities/Unary" => {
                let read = call.authority().unwrap_or_default().to_owned();
                grpc.unary(call, |req| async move {
                    let mut response = Response::new(authority_of(&req));
                    let read = read.parse().expect("a header value as sent");
                    response.metadata_mut().insert("x-call-authority", read);
                    Ok(response)
                })
                .await
            }
            "/test.Authorities/ClientStreaming" => {
                grpc.client_streaming(call, |req: Request<Streaming<Msg>>| async move {
                    Ok(Response::new(authority_of(&req)))
                })
                .await
            }
            "/test.Authorities/ServerStreaming" => {
                grpc.server_streaming(call, |req| async move {
                    let answer = authority_of(&req);
                    Ok(Response::new(futures_util::stream::iter([Ok(answer)])))
                })
                .await
            }
            "/test.Authorities/Streaming" => {
                grpc.streaming(call, |req: Request<Streaming<Msg>>| async move {
                    let answer = authority_of(&req);
                    let mut requests = req.into_inner();
                    while requests.next().await.is_some() {}
                    Ok(Response::new(futures_util::stream::iter([Ok(answer)])))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn request(uri: &str) -> http::request::Builder {
    http::Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
}

/// The answer of `req` on a server built by `server` around `service`.
async fn answer<S: NamedService + Service>(
    service: S,
    server: Server,
    req: http::Request<()>,
) -> common::Answer {
    let running = common::start(service, server).await;
    let mut send = common::connect(running.addr).await;
    let answer = common::call(&mut send, req, common::framed_msg(&Msg::default())).await;
    drop(send);
    running.shutdown().await;
    answer
}

/// The text `req` is answered with by `Authorities` on a plain server.
async fn text(req: http::Request<()>) -> String {
    let answer = answer(Authorities, Server::builder(), req).await;
    assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
    answer.decoded::<Msg>().remove(0).text
}

#[test]
fn every_kind_of_call_reads_the_authority() {
    rt::test(|| async {
        for method in ["Unary", "ClientStreaming", "ServerStreaming", "Streaming"] {
            let uri = format!("http://example.com:6648/test.Authorities/{method}");
            let req = request(&uri).body(()).unwrap();
            assert_eq!(text(req).await, "example.com:6648", "{method}");
        }
    });
}

#[test]
fn the_authority_falls_back_to_host() {
    rt::test(|| async {
        let req = request("/test.Authorities/Unary")
            .header("host", "by-host:1")
            .body(())
            .unwrap();
        assert_eq!(text(req).await, "by-host:1");
    });
}

/// A `host` that is no authority leaves the handler's `Request` without
/// one, while `Call::authority` reads the header as sent.
#[test]
fn a_host_that_is_no_authority_is_none() {
    rt::test(|| async {
        let req = request("/test.Authorities/Unary")
            .header("host", "not a host")
            .body(())
            .unwrap();
        let answer = answer(Authorities, Server::builder(), req).await;
        assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
        assert_eq!(answer.decoded::<Msg>()[0].text, "");
        assert_eq!(answer.headers["x-call-authority"], "not a host");
    });
}

/// A call with neither `:authority` nor `host` never reaches a handler: the
/// server refuses it first, as grpc-go does. So only a `host` that is no
/// authority leaves a served `Request` without one.
#[test]
fn a_call_without_authority_or_host_is_refused() {
    rt::test(|| async {
        let req = request("/test.Authorities/Unary").body(()).unwrap();
        let refused = answer(Authorities, Server::builder(), req).await;
        assert_eq!(refused.code(), Code::Internal);
        assert_eq!(
            refused.status().message(),
            "no :authority and no host header"
        );
    });
}

/// Passes calls to `example.com:6648` only.
fn only_example(authority: Option<&str>) -> Result<(), Status> {
    match authority {
        Some("example.com:6648") => Ok(()),
        other => Err(Status::permission_denied(format!("{other:?}"))),
    }
}

/// [`only_example`], around one service.
async fn check_call(call: &mut Call) -> Result<(), Status> {
    only_example(call.authority())
}

/// [`only_example`], before the server routes the call.
async fn check_head(request: &mut RequestHead<'_>) -> Result<(), Status> {
    only_example(request.authority())
}

#[test]
fn a_server_interceptor_reads_the_authority() {
    rt::test(|| async {
        let service = InterceptedService::new(Authorities, check_call);
        let req = request("http://example.com:6648/test.Authorities/Unary")
            .body(())
            .unwrap();
        let passed = answer(service, Server::builder(), req).await;
        assert_eq!(passed.code(), Code::Ok, "{:?}", passed.status());
        assert_eq!(passed.decoded::<Msg>()[0].text, "example.com:6648");

        let service = InterceptedService::new(Authorities, check_call);
        let req = request("http://other:1/test.Authorities/Unary")
            .body(())
            .unwrap();
        let refused = answer(service, Server::builder(), req).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.status().message(), r#"Some("other:1")"#);

        // As sent, though it is no authority.
        let service = InterceptedService::new(Authorities, check_call);
        let req = request("/test.Authorities/Unary")
            .header("host", "not a host")
            .body(())
            .unwrap();
        let refused = answer(service, Server::builder(), req).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.status().message(), r#"Some("not a host")"#);
    });
}

#[test]
fn an_authenticator_reads_the_authority() {
    rt::test(|| async {
        let server = || Server::builder().authenticate(check_head);
        let req = request("http://example.com:6648/test.Authorities/Unary")
            .body(())
            .unwrap();
        let passed = answer(Authorities, server(), req).await;
        assert_eq!(passed.code(), Code::Ok, "{:?}", passed.status());

        let req = request("/test.Authorities/Unary")
            .header("host", "other:1")
            .body(())
            .unwrap();
        let refused = answer(Authorities, server(), req).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.status().message(), r#"Some("other:1")"#);

        let req = request("/test.Authorities/Unary")
            .header("host", "not a host")
            .body(())
            .unwrap();
        let refused = answer(Authorities, server(), req).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.status().message(), r#"Some("not a host")"#);
    });
}
