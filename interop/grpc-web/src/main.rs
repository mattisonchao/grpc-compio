//! A grpc-web server for the grpc-web JS client (interop/grpc-web/client.mjs):
//! `test.Echo` with a unary, a server-streaming and a failing method, over
//! HTTP/1.1 and HTTP/2 with CORS. Listens on the address given as the first
//! argument (127.0.0.1:8080 by default).

use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status};
use grpc_compio_web::GrpcWebLayer;

/// `int64 value = 1`.
#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

/// `Echo` echoes; `Count` streams `0..value`; anything else fails
/// `NOT_FOUND` with the message `nope`.
struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(ProstCodec::<Num, Num>::default());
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
            _ => Status::not_found("nope"),
        }
    }
}

#[compio::main]
async fn main() {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_owned())
        .parse()
        .expect("an address such as 127.0.0.1:8080");
    println!("grpc-web echo server on {addr}");
    Server::builder()
        .listen(addr)
        .accept_http1(true)
        .http_adapter(GrpcWebLayer::new())
        .add_service(Echo)
        .serve()
        .await
        .expect("the server runs");
}
