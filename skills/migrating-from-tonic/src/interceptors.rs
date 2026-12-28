//! A tower stack, ported: a server interceptor that checks a token and
//! records every call's outcome, and a client's that adds the token.
//!
//! | tonic + tower | grpc-compio |
//! |---|---|
//! | `Server::builder().layer(ServiceBuilder::new().layer(..))` | `Server::builder().interceptor(i)`, once per interceptor, in order |
//! | a `tower::Layer` + `tower::Service` pair, `poll_ready`, boxed `Send` futures | one `Interceptor` trait: `async fn call(&self, call, next) -> Status` |
//! | wrapping the response body to see the end of a stream | `call.hook(h)`: `CallHook::on_end` runs once, however the call ends |
//! | `tonic::service::interceptor(f)`, `InterceptorLayer::new(f)` | nothing to wrap: `Server::builder().interceptor(f)`, with an async `f` |
//! | `XServer::with_interceptor(svc, f)`, `XClient::with_interceptor(channel, f)` | the same, with an async `f`; or `channel.interceptor(f)` for every client of the channel |
//! | `ServiceBuilder` over a `Channel` | `channel.interceptor(i)` with a `ClientInterceptor` |
//!
//! See the [interceptors-and-observers skill] for every hook.
//!
//! [interceptors-and-observers skill]: https://github.com/mattisonchao/grpc-compio/blob/main/skills/interceptors-and-observers/SKILL.md

use std::cell::RefCell;
use std::rc::Rc;

use grpc_compio::client::Endpoint;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::{Call, Server};
use grpc_compio::service::{CallHook, Interceptor, Next};
use grpc_compio::{Code, Request, Status};

use crate::echo::EchoService;
use crate::pb::EchoRequest;
use crate::pb::echo_client::EchoClient;
use crate::pb::echo_server::EchoServer;
use crate::serve::with_server;

/// The calls a [`RequireToken`] saw end: method path and status code.
pub type Outcomes = Rc<RefCell<Vec<(String, Code)>>>;

/// Ends calls without the right `authorization` header `UNAUTHENTICATED`,
/// and records how every call ended.
///
/// A tower version needs a `Layer`, a `Service` with `poll_ready`, a
/// boxed `Send` future and an `Arc<Mutex<..>>` for the record. Here the
/// interceptor lives on one slot, so the record is an `Rc<RefCell<..>>`.
#[derive(Debug, Clone)]
pub struct RequireToken {
    token: &'static str,
    outcomes: Outcomes,
}

impl Interceptor for RequireToken {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        call.hook(Record {
            path: call.path().to_owned(),
            outcomes: self.outcomes.clone(),
        });
        let authorized = call
            .headers()
            .get("authorization")
            .is_some_and(|value| value == self.token);
        if !authorized {
            // Ends the call here; the handler never runs.
            return Status::unauthenticated("missing or wrong token");
        }
        next.run(call).await
    }
}

/// Records one call's end.
struct Record {
    path: String,
    outcomes: Outcomes,
}

impl CallHook for Record {
    fn on_end(&self, status: &mut Status) {
        self.outcomes
            .borrow_mut()
            .push((self.path.clone(), status.code()));
    }
}

/// Serves behind [`RequireToken`] and calls with and without the token.
///
/// # Errors
///
/// If a call answers something else.
pub async fn run() -> crate::Result {
    let outcomes = Outcomes::default();
    let router = Server::builder()
        .interceptor(RequireToken {
            token: "Bearer secret",
            outcomes: outcomes.clone(),
        })
        .add_service(EchoServer::new(EchoService::default()));

    with_server(router, |addr| async move {
        let channel = Endpoint::from_shared(format!("http://{addr}"))?.connect_lazy();

        // On one client: a closure, async and `Fn` rather than `FnMut`, that
        // gets the call's path and changes its request in place.
        let token = MetadataValue::from_static("Bearer secret");
        let client = EchoClient::with_interceptor(
            channel.clone(),
            async move |_: &str, req: &mut Request<()>| {
                req.metadata_mut().insert("authorization", token.clone());
                Ok(())
            },
        );
        let request = EchoRequest {
            message: "let me in".to_owned(),
        };
        let reply = client.unary_echo(request.clone()).await?;
        assert_eq!(reply.into_inner().message, "let me in");

        // The same channel without the interceptor: the server refuses it.
        let refused = EchoClient::new(channel.clone())
            .unary_echo(request.clone())
            .await
            .expect_err("no token");
        assert_eq!(refused.code(), Code::Unauthenticated);

        // On the channel: every client made from it sends the token.
        let channel = channel.interceptor(async |_: &str, req: &mut Request<()>| {
            req.metadata_mut()
                .insert("authorization", MetadataValue::from_static("Bearer secret"));
            Ok(())
        });
        EchoClient::new(channel).unary_echo(request).await?;
        crate::Result::Ok(())
    })
    .await??;

    let path = "/echo.Echo/UnaryEcho".to_owned();
    assert_eq!(
        *outcomes.borrow(),
        [
            (path.clone(), Code::Ok),
            (path.clone(), Code::Unauthenticated),
            (path, Code::Ok),
        ]
    );
    Ok(())
}
