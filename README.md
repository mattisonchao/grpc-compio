# grpc-compio

A [tonic]-like gRPC framework for the [compio] runtime (thread-per-core, io_uring), built on [`h2`].

> Status: design stage. See [DESIGN.md](DESIGN.md). No code yet.

## Why

tonic needs tokio, hyper, tower and `Send` handlers. Thread-per-core services on compio keep `!Send` state on each core, and need control over HTTP/2 flow control so one held stream doesn't stall a connection. grpc-compio keeps tonic's API shape (`Request`, `Response`, `Status`, `Streaming`, `Codec`, generated `FooServer`/`FooClient`) but:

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
