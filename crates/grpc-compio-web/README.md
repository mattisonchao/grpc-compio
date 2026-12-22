# grpc-compio-web

grpc-web for [grpc-compio](https://github.com/mattisonchao/grpc-compio)
servers. Browsers can call gRPC services directly over HTTP/1.1 or HTTP/2,
without a proxy. It supports `application/grpc-web` and
`application/grpc-web-text` (with or without `+proto`), unary and
server-streaming calls, and CORS.

```rust,ignore
use grpc_compio::server::Server;
use grpc_compio_web::{Cors, GrpcWebLayer};

Server::builder()
    .listen(addr)
    .accept_http1(true)
    .http_adapter(GrpcWebLayer::new().cors(Cors::new().allow_origins(["https://app.example.com"])))
    .add_service(greeter)
    .serve()
    .await?;
```

Services stay the same: a grpc-web call reaches them as an ordinary
gRPC call. Plain gRPC clients keep using HTTP/2 on the same port.
