# grpc-compio-otel

OpenTelemetry metrics for [grpc-compio](https://github.com/mattisonchao/grpc-compio)
servers and clients, with the instrument names, units and attributes of gRFC
[A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md)
(`grpc.server.call.duration`, `grpc.client.attempt.started`, ...), so
dashboards built for other gRPC implementations work unchanged.

```rust,ignore
use grpc_compio_otel::{OtelChannel, OtelObserver};

let meter = opentelemetry::global::meter("my-service");

// Server: an observer on each core's builder.
Server::builder()
    .observer(OtelObserver::new(&meter))
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve(addr)
    .await?;

// Client: wrap the channel; the target becomes the grpc.target attribute.
let client = GreeterClient::new(OtelChannel::new(channel, &meter, "dns:///greeter:50051"));
```

- Guide: [observability skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/observability/SKILL.md)
- API: [docs.rs/grpc-compio-otel](https://docs.rs/grpc-compio-otel)

License: Apache-2.0
