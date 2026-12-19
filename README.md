<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" width="160" alt="grpc-compio logo">
  </picture>
</p>

<h2 align="center">grpc-compio</h2>

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux). Handlers run on the core that accepted the call, with no `Send` bound, over HTTP/2 and experimental HTTP/3. The API is similar to [tonic]'s and changes where the per-core model needs it.

<p align="center">
  <a href="#getting-started">Getting Started</a> | <a href="https://docs.rs/grpc-compio">Documentation</a> | <a href="ARCHITECTURE.md">Architecture</a> | <a href="CHANGELOG.md">Changelog</a>
</p>

<p align="center">
  <a href="https://crates.io/crates/grpc-compio"><img src="https://img.shields.io/crates/v/grpc-compio.svg" alt="crates.io"></a>
  <a href="https://docs.rs/grpc-compio"><img src="https://img.shields.io/docsrs/grpc-compio" alt="docs.rs"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml"><img src="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

### Why grpc-compio

tonic needs tokio, hyper, tower and `Send` handlers. Thread-per-core services on compio keep `!Send` state on each core, and need control over HTTP/2 flow control so one held stream doesn't stall a connection. grpc-compio keeps tonic's names (`Request`, `Response`, `Status`, `Streaming`, `Codec`, generated `FooServer`/`FooClient`), but:

- handlers are plain `async fn` with no `Send` bound, and run on the core that accepted the call,
- every core accepts its own connections (`SO_REUSEPORT`), and core routing runs each call on the core that owns its key,
- window capacity is released only when the application takes a message.

### Features

- All four call kinds on server and client, deadlines, cancellation, metadata and rich status details.
- Code generation from `.proto` files (`grpc-compio-build`), with a vendored `protoc`.
- Keep-alive, max connection idle and age, graceful shutdown, per-stream flow control, message size limits.
- Serving on every core, and core routing by key.
- Interceptors and call observers; OpenTelemetry metrics come in a later release.
- Load balancing (pick_first, round_robin) over static and DNS resolvers, with connection backoff and wait-for-ready.
- TLS and mutual TLS (rustls), compression (gzip, deflate, zstd), Unix domain sockets and an in-process transport.
- The health (`grpc-compio-health`) and reflection (`grpc-compio-reflection`) services.
- Experimental HTTP/3 over QUIC (`http3` feature).

Interop is tested against gRPC C++, grpc-go and Rust implementations, and every test also runs on a deterministic simulator. See [ARCHITECTURE.md](ARCHITECTURE.md) for how it works.

### Install

```toml
[dependencies]
grpc-compio = "0.1"
compio = { version = "0.19", features = ["macros"] }
prost = "0.14"

[build-dependencies]
grpc-compio-build = "0.1"
```

Optional features of `grpc-compio`: `tls` (rustls), `gzip`, `deflate` and `zstd` (compression), and `http3` (experimental, implies `tls`).

### Getting started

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


### Contributing

Issues and pull requests are welcome. Every change runs `cargo fmt`, `cargo clippy` and the test suite on compio and on the deterministic simulator (`RUSTFLAGS="--cfg grpc_compio_sim"`), as in [CI](.github/workflows/ci.yml).

### License

Copyright the grpc-compio authors. Licensed under the [Apache License, Version 2.0](LICENSE).

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
