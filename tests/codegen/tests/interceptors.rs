//! Interceptors and call hooks around a generated server and a generated
//! client: the hooks see each message as the generated code encodes it. Runs on
//! compio and on compio-sim.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use std::cell::RefCell;
use std::rc::Rc;

use bytes::Bytes;
use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use grpc_compio::client::{ClientStream, Endpoint};
use grpc_compio::server::Call;
use grpc_compio::server::Server;
use grpc_compio::service::{CallHook, CallType, ClientInterceptor, ClientNext, Interceptor, Next};
use grpc_compio::{Request, Status, rt};
use prost::Message;

/// Multiplies the value of each request message by `request` and adds
/// `response` to each response message's.
struct Scale {
    request: i64,
    response: i64,
}

fn map(message: Bytes, f: impl Fn(i64) -> i64) -> Result<Bytes, Status> {
    let mut n = Num::decode(message).map_err(|e| Status::internal(e.to_string()))?;
    n.value = f(n.value);
    Ok(n.encode_to_vec().into())
}

impl CallHook for Scale {
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        map(message, |v| v * self.request)
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        map(message, |v| v + self.response)
    }
}

/// Server: requests ×10, responses +1; logs the call type.
struct ServerScale(Rc<RefCell<Vec<Option<CallType>>>>);

impl Interceptor for ServerScale {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        self.0.borrow_mut().push(call.call_type());
        call.hook(Scale {
            request: 10,
            response: 1,
        });
        next.run(call).await
    }
}

/// Client: requests ×3, responses +100.
struct ClientScale;

impl ClientInterceptor for ClientScale {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let stream = next.run(path, request).await?;
        stream.hook(Scale {
            request: 3,
            response: 100,
        });
        Ok(stream)
    }
}

#[test]
fn generated_server_and_client_through_interceptors() {
    rt::test(|| async {
        let types = Rc::default();
        let server = start(
            MathServer::new(Calc::default()),
            Server::builder().interceptor(ServerScale(Rc::clone(&types))),
        )
        .await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy()
            .interceptor(ClientScale);
        let client = MathClient::new(channel.clone());

        // 1 ×3 ×10 = 30, doubled 60, +1 +100.
        let r = client.double(Num { value: 1 }).await.unwrap();
        assert_eq!(r.into_inner().value, 161);

        // (1 + 2) ×3 ×10 = 90, +1 +100.
        let nums = futures_util::stream::iter([Num { value: 1 }, Num { value: 2 }]);
        let r = client.sum(nums).await.unwrap();
        assert_eq!(r.into_inner().value, 191);

        // 1 ×30 = 30 messages, each +101.
        let mut counted = client.count(Num { value: 1 }).await.unwrap().into_inner();
        let mut values = Vec::new();
        while let Some(n) = counted.message().await.unwrap() {
            values.push(n.value);
        }
        assert_eq!(values, (101..131).collect::<Vec<_>>());

        assert_eq!(
            *types.borrow(),
            [
                Some(CallType::Unary),
                Some(CallType::ClientStreaming),
                Some(CallType::ServerStreaming)
            ]
        );
        channel.close();
        server.shutdown().await;
    });
}
