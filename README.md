# grpc-compio

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux): handlers run on the core that accepted the call with no `Send` bound, over HTTP/2 ([`h2`]) and, from 0.2, HTTP/3. Its API is similar to [tonic]'s and changes where the per-core model needs it.

> Status: in development, not yet released. Working today: all call kinds on server and client, code generation, deadlines, cancellation, keep-alive, per-stream flow control, serving on every core, interceptors, load balancing, Unix and in-process transports, and the health and reflection services. Interop is tested against gRPC C++, grpc-go and Rust. See [ARCHITECTURE.md](ARCHITECTURE.md) for how it works.

## Why

tonic needs tokio, hyper, tower and `Send` handlers. Thread-per-core services on compio keep `!Send` state on each core, and need control over HTTP/2 flow control so one held stream doesn't stall a connection. grpc-compio keeps tonic's names (`Request`, `Response`, `Status`, `Streaming`, `Codec`, generated `FooServer`/`FooClient`), but:

- handlers are plain `async fn` with no `Send` bound, and run on the core that accepted the call,
- every core accepts its own connections (`SO_REUSEPORT`),
- window capacity is released only when the application takes a message.

## Example

`build.rs`:

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/helloworld/helloworld.proto")?;
    Ok(())
}
```

Server: handlers are plain `async fn` and can keep per-core state without `Send` or locks.

```rust
use std::cell::Cell;

use grpc_compio::transport::Server;
use grpc_compio::{Request, Response, Status};

pub mod hello_world {
    grpc_compio::include_proto!("helloworld");
}
use hello_world::greeter_server::{Greeter, GreeterServer};
use hello_world::{HelloReply, HelloRequest};

#[derive(Default)]
struct MyGreeter {
    greeted: Cell<u64>,
}

impl Greeter for MyGreeter {
    async fn say_hello(&self, request: Request<HelloRequest>) -> Result<Response<HelloReply>, Status> {
        self.greeted.set(self.greeted.get() + 1);
        let message = format!("Hello {}!", request.into_inner().name);
        Ok(Response::new(HelloReply { message }))
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    Server::builder()
        .add_service(GreeterServer::new(MyGreeter::default()))
        .serve("[::1]:50051".parse()?)
        .await?;
    Ok(())
}
```

Client: methods take `&self`, so one client can run many calls at once.

```rust
use hello_world::greeter_client::GreeterClient;

let client = GreeterClient::connect("http://[::1]:50051").await?;
let reply = client.say_hello(HelloRequest { name: "compio".into() }).await?;
```

The full helloworld and routeguide examples are in [`examples/`](examples).

## License

Apache-2.0. Files adapted from other projects (tonic and grpc-rust under MIT; Oxia, gRPC and grpc-go under Apache-2.0) keep their original copyright and license notice in their headers.

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
[`h2`]: https://github.com/hyperium/h2
