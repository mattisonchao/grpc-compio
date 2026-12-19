//! `with_interceptor` on a generated server and a generated client. Runs on
//! compio and under the deterministic runtime.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use grpc_compio::client::Endpoint;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::NamedService;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, Status, rt};

/// Lets calls with the token in, and tags them for `Calc` to echo.
fn auth(mut req: Request<()>) -> Result<Request<()>, Status> {
    match req.metadata().get("authorization") {
        Some(t) if t == "Bearer ok" => {
            req.metadata_mut()
                .insert("x-tag", MetadataValue::from_static("checked"));
            Ok(req)
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}

fn add_token(mut req: Request<()>) -> Result<Request<()>, Status> {
    req.metadata_mut()
        .insert("authorization", MetadataValue::from_static("Bearer ok"));
    Ok(req)
}

#[test]
fn generated_server_and_client_with_interceptors() {
    rt::test(|| async {
        let calc = Calc::default();
        let calls = calc.calls.clone();
        let service = MathServer::with_interceptor(calc, auth);
        fn name_of<S: NamedService>(_: &S) -> &'static str {
            S::NAME
        }
        assert_eq!(name_of(&service), "test.Math");
        let server = start(service, Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();

        // Without the token: rejected before the handler.
        let plain = MathClient::new(channel.clone());
        let err = plain.double(Num { value: 1 }).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert_eq!(calls.get(), 0);

        // The client's interceptor adds it.
        let client = MathClient::with_interceptor(channel.clone(), add_token);
        let r = client.double(Num { value: 21 }).await.unwrap();
        assert_eq!(r.metadata().get("x-tag").unwrap(), "checked");
        assert_eq!(r.into_inner().value, 42);
        assert_eq!(calls.get(), 1);

        channel.close();
        server.shutdown().await;
    });
}
