# grpc-compio-otel

OpenTelemetry metrics and tracing for [grpc-compio](https://github.com/mattisonchao/grpc-compio)
servers and clients, with the instrument names, units and attributes of gRFC
[A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md)
(`grpc.server.call.duration`, `grpc.client.attempt.started`, ...), so
dashboards built for other gRPC implementations work unchanged.

**The histograms need an OpenTelemetry SDK with `MetricProducer`.** The call
metrics are recorded through [nanometer](https://docs.rs/nanometer), per slot,
with no lock and no allocation per call. Its counters export through any SDK;
its histograms (durations, sizes) only when the app registers
`nanometer::Producer`, which needs the patched SDK
([opentelemetry-rust#3802](https://github.com/open-telemetry/opentelemetry-rust/pull/3802);
the crate docs show the `[patch.crates-io]` lines). With the official SDK alone
there are no call times, sizes or call statuses. The crate needs Rust 1.99 and
`opentelemetry` 0.33.1 exactly. Give every observer of a process the same
provider.

```rust,ignore
use grpc_compio_otel::OtelObserver;

let provider = opentelemetry::global::meter_provider();

// Server: an observer on each slot's builder.
Server::builder()
    .listen(addr)
    .observer(OtelObserver::new(&*provider))
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve()
    .await?;

// Client: an observer on each slot's channel; the target becomes the
// grpc.target attribute.
let channel = channel.observer(OtelObserver::client(&*provider, "dns:///greeter:50051"));
let client = GreeterClient::new(channel);
```

The crate only records, in the scope `grpc-compio` of the provider it is
given: the app picks the OpenTelemetry SDK and the exporter. For Prometheus,
use the official
[`opentelemetry-prometheus`](https://docs.rs/opentelemetry-prometheus)
exporter behind a small `/metrics` service on grpc-compio's `HttpServer`
(see the http-server skill), and register
`HistogramCollector` (the `prometheus` feature) in its registry for
the histograms.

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
