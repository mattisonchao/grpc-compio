# grpc-compio-otel

OpenTelemetry metrics and tracing for [grpc-compio](https://github.com/mattisonchao/grpc-compio)
servers and clients, with the instrument names, units and attributes of gRFC
[A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md)
(`grpc.server.call.duration`, `grpc.client.attempt.started`, ...), so
dashboards built for other gRPC implementations work unchanged.

```rust,ignore
use grpc_compio_otel::OtelObserver;

let meter = opentelemetry::global::meter("my-service");

// Server: an observer on each slot's builder.
Server::builder()
    .listen(addr)
    .observer(OtelObserver::new(&meter))
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve()
    .await?;

// Client: an observer on each slot's channel; the target becomes the
// grpc.target attribute.
let channel = channel.observer(OtelObserver::client(&meter, "dns:///greeter:50051"));
let client = GreeterClient::new(channel);
```

The crate only records into the meter it is given: the app picks the
OpenTelemetry SDK and the exporter. For Prometheus, use the official
[`opentelemetry-prometheus`](https://docs.rs/opentelemetry-prometheus)
exporter behind a small `/metrics` HTTP service.

Tracing ([A72](https://github.com/grpc/proposal/blob/master/A72-open-telemetry-tracing.md)):
grpc-compio's `tracing` spans become OpenTelemetry spans through
`tracing-opentelemetry`, and `OtelPropagator` links client and server across
the wire with W3C `traceparent` (and optionally `grpc-trace-bin`):

```rust,ignore
use grpc_compio_otel::OtelPropagator;

let endpoint = Endpoint::from_static("http://[::1]:50051").trace_propagator(OtelPropagator::new());
let server = Server::builder().trace_propagator(OtelPropagator::new());
```

- Guide: [observability skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/observability/SKILL.md)
- Tracing guide: [tracing skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/tracing/SKILL.md)
- API: [docs.rs/grpc-compio-otel](https://docs.rs/grpc-compio-otel)

License: Apache-2.0
