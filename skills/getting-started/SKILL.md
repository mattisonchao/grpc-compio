---
name: getting-started
description: Install grpc-compio and write a first gRPC server and client with code generation. Use when starting a new grpc-compio project.
---

# Getting started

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

The full helloworld and routeguide examples are in [`examples/`](../../examples).


