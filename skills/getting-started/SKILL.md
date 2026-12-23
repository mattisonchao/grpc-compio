---
name: getting-started
description: Install grpc-compio and write a first gRPC server and client with code generation. Use when starting a new grpc-compio project.
---

# Getting started

This folder is a complete project: the `helloworld` proto, a server and a client. Run it from the repository root:

```sh
cargo run -p skill-getting-started --bin helloworld-server
cargo run -p skill-getting-started --bin helloworld-client   # in a second terminal
```

| File | What it is |
|---|---|
| [`proto/helloworld/helloworld.proto`](proto/helloworld/helloworld.proto) | The `Greeter` service |
| [`build.rs`](build.rs) | Generates the server trait and the client |
| [`src/server.rs`](src/server.rs) | The server on `[::1]:50051` |
| [`src/client.rs`](src/client.rs) | A client that calls `SayHello` |
| [`Cargo.toml`](Cargo.toml) | Dependencies (in your project: the ones below) |

## 1. Dependencies

```toml
[dependencies]
grpc-compio = "0.13"
compio = { version = "0.19", features = ["macros"] }
prost = "0.14"

[build-dependencies]
grpc-compio-build = "0.13"
```

Optional features: `tls`, `gzip`, `deflate`, `zstd`, `http3`. See [cargo features](../reference/cargo-features.md).

## 2. Code generation

`build.rs` turns the proto into Rust with a vendored `protoc`, so nothing needs installing:

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/helloworld/helloworld.proto")?;
    Ok(())
}
```

`grpc_compio::include_proto!("helloworld")` then brings in the messages, `greeter_server::{Greeter, GreeterServer}` and `greeter_client::GreeterClient`.

## 3. The server

Handlers are plain `async fn` and can keep per-slot state without `Send` or locks:

```rust
use std::cell::Cell;

use grpc_compio::server::Server;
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
        .listen("[::1]:50051".parse()?)
        .add_service(GreeterServer::new(MyGreeter::default()))
        .serve()
        .await?;
    Ok(())
}
```

This serves on one slot. To serve on every slot, see the [server skill](../server/SKILL.md).

## 4. The client

Client methods take `&self`, so one client can run many calls at once:

```rust
use hello_world::greeter_client::GreeterClient;

let client = GreeterClient::connect("http://[::1]:50051").await?;
let reply = client.say_hello(HelloRequest { name: "compio".into() }).await?;
println!("{}", reply.into_inner().message);
```

## What happens on a call

```mermaid
sequenceDiagram
    participant C as GreeterClient
    participant Ch as Channel
    participant S as Server slot
    participant H as MyGreeter
    C->>Ch: say_hello(request)
    Ch->>S: HTTP/2 stream, headers and message
    S->>H: say_hello on the accepting slot
    H-->>S: Ok(Response)
    S-->>Ch: headers, message, trailers with grpc-status
    Ch-->>C: Ok(Response)
```

The channel connects on the first call and keeps the HTTP/2 connection for the next ones. On the server, the call runs as a task on the slot that accepted the connection. An `Err(Status)` from the handler reaches the client as the same `Status`.

## Next

- [Streaming](../streaming/SKILL.md): the four call kinds, with the routeguide example.
- [Server](../server/SKILL.md) and [client](../client/SKILL.md) options.
- [All skills](../README.md).
