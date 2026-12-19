<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" width="160" alt="grpc-compio logo">
  </picture>
</p>

<h2 align="center">grpc-compio</h2>

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux). Handlers run on the core that accepted the call, with no `Send` bound, over HTTP/2 and HTTP/3.

<p align="center">
  <a href="#getting-started">Getting Started</a> | <a href="https://docs.rs/grpc-compio">Documentation</a> | <a href="ARCHITECTURE.md">Architecture</a> | <a href="https://github.com/mattisonchao/grpc-compio/releases">Releases</a>
</p>

<p align="center">
  <a href="https://crates.io/crates/grpc-compio"><img src="https://img.shields.io/crates/v/grpc-compio.svg" alt="crates.io"></a>
  <a href="https://docs.rs/grpc-compio"><img src="https://img.shields.io/docsrs/grpc-compio" alt="docs.rs"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml"><img src="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

### Why grpc-compio

Thread-per-core services keep their state on each core and never share it across threads. Existing Rust gRPC stacks are built on tokio, hyper and tower, and require `Send` handlers, so they don't fit that model. grpc-compio is built for it from the ground up: on compio and io_uring, with HTTP/2 flow control under the application's control (window capacity is released only when a handler takes a message, so one slow stream never stalls the others on its connection), and with HTTP/3 alongside HTTP/2.

### Compatibility

grpc-compio speaks the standard gRPC protocol, so its clients and servers work with every other gRPC implementation. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust:

- unary, client, server and bidirectional streaming, empty streams and large messages,
- custom metadata, status codes and messages, unimplemented methods and services,
- cancellation, deadlines and timeouts,
- compressed requests and responses,
- per-call credentials and connection scaling.

HTTP/3 follows gRFC G2; most other gRPC implementations don't speak it yet, so connections to them use HTTP/2.

### The async per-core model

grpc-compio runs one compio runtime per core and keeps everything a call touches on that core:

- **Each core serves its own connections.** Every core binds the same port (`SO_REUSEPORT`) and accepts its own connections; a connection, its HTTP/2 state and its calls stay on that core for life.
- **Handlers are plain `async fn` with no `Send` bound.** Per-core state lives in `Rc` and `RefCell`, with no locks and no atomics on the request path.
- **One owner per piece of state.** Connections, channels and cores are run by small state machines that own their state; other tasks talk to them through a queue on the same core or read a snapshot they publish, so the hot path never waits on a lock or another thread.
- **Core routing.** Calls can carry a key (a shard, a tenant, a partition). With `route_by`, the server runs each call on the core that owns its key, handing it over through that core's inbox, so per-key state needs no synchronization at all. If ownership moves, the call follows it.
- **Placement prediction on the client (planned).** The client computes the owning core with the same placement function and sends the call on a connection that lands on that core, so the server never has to hand it over.

### Features

Grouped as in gRPC's own guides.

| Feature | Status |
|---|---|
| Unary, server, client and bidirectional streaming | Supported |
| Code generation from `.proto` (`grpc-compio-build`, vendored `protoc`) | Supported |
| Metadata, status codes and rich error details | Supported |
| Deadlines and cancellation | Supported |
| Wait-for-ready, connection backoff | Supported |
| Keepalive, max connection idle and age | Supported |
| Flow control (per-stream, released as the application reads) | Supported |
| Graceful shutdown | Supported |
| Message size limits | Supported |
| Compression (gzip, deflate, zstd) | Supported |
| Interceptors and call observers | Supported |
| Authentication: TLS and mutual TLS (rustls) | Supported |
| Name resolution: static and DNS | Supported |
| Load balancing: pick_first and round_robin | Supported |
| Health checking (`grpc-compio-health`) | Supported |
| Reflection (`grpc-compio-reflection`) | Supported |
| Transports: TCP, Unix domain sockets, in-process | Supported |
| HTTP/3 over QUIC (gRFC G2, `http3` feature) | Supported |
| Core routing (server) | Supported |
| Placement prediction (client core routing) | Planned |
| Service config, retry, hedging, retry throttling | Planned |
| Call and composite credentials, authorization policy | Planned |
| OpenTelemetry metrics, channelz, binary logging, custom backend metrics (ORCA) | Planned |
| More load-balancing policies (weighted round robin, ring hash, least request, outlier detection) | Planned |
| xDS | Planned |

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

Optional features of `grpc-compio`: `tls` (rustls), `gzip`, `deflate` and `zstd` (compression), and `http3` (HTTP/3 over QUIC; implies `tls`). Each is off by default, so builds compile only what you use.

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
