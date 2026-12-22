//! The helloworld server: answers `SayHello` on `[::1]:50051`.
//!
//! ```text
//! cargo run -p skill-getting-started --bin helloworld-server
//! ```

use std::cell::Cell;

use grpc_compio::server::Server;
use grpc_compio::{Request, Response, Status};

use hello_world::greeter_server::{Greeter, GreeterServer};
use hello_world::{HelloReply, HelloRequest};

#[allow(missing_docs)]
pub mod hello_world {
    grpc_compio::include_proto!("helloworld");
}

/// Greets callers, counting them in a plain `Cell`: handlers run on one
/// slot and need no `Send` or `Sync`.
#[derive(Default)]
struct MyGreeter {
    greeted: Cell<u64>,
}

impl Greeter for MyGreeter {
    async fn say_hello(
        &self,
        request: Request<HelloRequest>,
    ) -> Result<Response<HelloReply>, Status> {
        println!("Got a request from {:?}", request.remote_addr());
        self.greeted.set(self.greeted.get() + 1);
        let reply = HelloReply {
            message: format!(
                "Hello {}! (greeting #{})",
                request.into_inner().name,
                self.greeted.get()
            ),
        };
        Ok(Response::new(reply))
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::1]:50051".parse()?;
    println!("GreeterServer listening on {addr}");
    Server::builder()
        .listen(addr)
        .add_service(GreeterServer::new(MyGreeter::default()))
        .serve()
        .await?;
    Ok(())
}
