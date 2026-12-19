# grpc-compio

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux): handlers run on the core that accepted the call with no `Send` bound, over HTTP/2 ([`h2`]) and, from 0.2, HTTP/3. Its API is similar to [tonic]'s and changes where the per-core model needs it.

> Status: in development, not yet usable. See [ARCHITECTURE.md](ARCHITECTURE.md) for how it works. Done so far: core types, codec, a runtime layer over compio with a deterministic test runtime, and the server for unary calls. Streaming, the client and code generation come next.

## Why

tonic needs tokio, hyper, tower and `Send` handlers. Thread-per-core services on compio keep `!Send` state on each core, and need control over HTTP/2 flow control so one held stream doesn't stall a connection. grpc-compio keeps tonic's names (`Request`, `Response`, `Status`, `Streaming`, `Codec`, generated `FooServer`/`FooClient`), but:

- handlers are plain `async fn` with no `Send` bound, and run on the core that accepted the call,
- every core accepts its own connections (`SO_REUSEPORT`),
- window capacity is released only when the application takes a message.

## Planned example

```rust
use grpc_compio::{Request, Response, Status, transport::Server};

struct MyGreeter;

impl Greeter for MyGreeter {
    async fn say_hello(&self, req: Request<HelloRequest>) -> Result<Response<HelloReply>, Status> {
        let name = req.into_inner().name;
        Ok(Response::new(HelloReply { message: format!("Hello {name}!") }))
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    Server::builder()
        .add_service(GreeterServer::new(MyGreeter))
        .serve("[::1]:50051".parse()?)
        .await?;
    Ok(())
}
```

## License

Apache-2.0. Parts adapted from tonic keep tonic's MIT notice (see `THIRD-PARTY.md` once added).

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
[`h2`]: https://github.com/hyperium/h2
