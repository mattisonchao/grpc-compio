//! `Request::authority` on the server: the authority the client named, in
//! every kind of call, in a server interceptor and in an authenticator, from
//! `:authority` or else `host`. Over HTTP/2 here; HTTP/3 and grpc-web over
//! HTTP/1.1 have their own tests.

use crate::common;

use futures_util::StreamExt;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::service::{InterceptedService, InterceptorLayer};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// `request`'s authority as a message.
fn authority_of<T>(request: &Request<T>) -> Msg {
    let authority = request.authority().expect("a served call has an authority");
    Msg {
        text: authority.to_string(),
    }
}

/// Answers each kind of call with the authority its `Request` reports.
struct Authorities;

impl NamedService for Authorities {
    const NAME: &'static str = "test.Authorities";
}

impl Service for Authorities {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Authorities/Unary" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(authority_of(&req))) },
                )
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

/// Passes calls to `example.com:6648` only.
fn only_example(request: Request<()>) -> Result<Request<()>, Status> {
    match request.authority().map(|authority| authority.as_str()) {
        Some("example.com:6648") => Ok(request),
        other => Err(Status::permission_denied(format!("{other:?}"))),
    }
}

#[test]
fn a_server_interceptor_reads_the_authority() {
    rt::test(|| async {
        let service = InterceptedService::new(Authorities, only_example);
        let req = request("http://example.com:6648/test.Authorities/Unary")
            .body(())
            .unwrap();
        let passed = answer(service, Server::builder(), req).await;
        assert_eq!(passed.code(), Code::Ok, "{:?}", passed.status());
        assert_eq!(passed.decoded::<Msg>()[0].text, "example.com:6648");

        let service = InterceptedService::new(Authorities, only_example);
        let req = request("http://other:1/test.Authorities/Unary")
            .body(())
            .unwrap();
        let refused = answer(service, Server::builder(), req).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.status().message(), r#"Some("other:1")"#);
    });
}

#[test]
fn an_authenticator_reads_the_authority() {
    rt::test(|| async {
        let server = || Server::builder().authenticate(InterceptorLayer::new(only_example));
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
    });
}
