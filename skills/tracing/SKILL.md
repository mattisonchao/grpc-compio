---
name: tracing
description: See the tracing spans and events grpc-compio emits for calls and connections, subscribe to them, hook your own per-call telemetry with call observers, and record gRFC A66 OpenTelemetry metrics with grpc-compio-otel. Use when adding logs, metrics or tracing to a grpc-compio service.
---

# Tracing and metrics

## Spans and events

grpc-compio reports every call and connection as [`tracing`](https://docs.rs/tracing) spans, with events inside them, all under the `grpc_compio` target. With no subscriber, or with their level off, they cost one check per call; a disabled call span doesn't even read the clock.

| Span | Level | Fields |
|---|---|---|
| `grpc.server` | `INFO` | `otel.name` (`Recv.<pkg.Service>.<Method>`), `otel.kind="server"`, `rpc.system="grpc"`, `rpc.service`, `rpc.method`, `rpc.call_type`, `peer`, then `grpc.code`, `duration_us`, `otel.status_code`, `otel.status_description` |
| `grpc.client` | `INFO` | `otel.name` (`Sent.<pkg.Service>.<Method>`), `otel.kind="client"`, `rpc.system="grpc"`, `rpc.service`, `rpc.method`, `rpc.call_type`, `target`, `peer`, then `grpc.code`, `duration_us`, `retry_delay_us`, `otel.status_code`, `otel.status_description` |
| `grpc.client.attempt` | `INFO` | child of `grpc.client`, one per attempt: `otel.name` (`Attempt.<pkg.Service>.<Method>`), `previous-rpc-attempts`, `transparent-retry`, then `peer`, `grpc.code`, `otel.status_code`, `otel.status_description` |
| `grpc.server.connection` | `DEBUG` | `peer`, `local` |
| `grpc.client.connection` | `DEBUG` | `target`, then `peer` |

- `rpc.service` and `rpc.method` split the path `/package.Service/Method`; `rpc.call_type` is `unary`, `client_streaming`, `server_streaming`, `bidi_streaming` or `unknown`.
- When a call ends, `grpc.code` gets the status code's name (such as `DeadlineExceeded`) and `duration_us` its duration; on the server it counts from when the request head arrived, as the deadline does. Deadlines, cancellations and client resets are recorded too. A failed call also logs a `DEBUG` event `call failed` with `grpc.code` and `grpc.message`.
- Connection spans hold `DEBUG` events: on the server `connection accepted`, the TLS and HTTP/2 handshake results, `sending GOAWAY` and `connection closed` (with `reason`); on the client `connecting`, `connect attempt failed`, `connected`, the handshakes, `received GOAWAY`, `closing connection`, `connection closed` and `connect failed`.

### gRFC A72 (OpenTelemetry tracing)

The call and attempt spans follow [gRFC A72](https://github.com/grpc/proposal/blob/master/A72-open-telemetry-tracing.md). The `tracing` names stay fixed so filters keep working; A72's names are in `otel.name`, which [`tracing-opentelemetry`](https://docs.rs/tracing-opentelemetry) uses as the span name, as it uses `otel.kind` and `otel.status_code`/`otel.status_description` for the kind and status. A call that ends OK leaves its status unset; any other code makes it `error` with the status message.

- Each attempt of a client call (the first, each retry, each hedge, each transparent retry) has a `grpc.client.attempt` span under the call's. Its pick and connection events are its children. `retry_delay_us` on the call is the time it spent with no attempt in flight (gRFC A45).
- Messages are `DEBUG` events, `Outbound message` and `Inbound message`, with `sequence-id` (numbered from 0 each way, per span), `message-size` (before compression) and `message-size-compressed` (when compressed). They go to the attempt span on the client and the call span on the server.
- `Delayed LB pick complete` (`DEBUG`) marks an attempt that waited for a pick, and `Delayed name resolution complete` one that waited for the resolver. A72 puts the name-resolution event on the call span; here it is on the attempt span, where the wait happens.
- **A complete A72 trace needs `debug` for the `grpc_compio` target** (for example `grpc_compio=debug`); at `info` you get the spans without the message events.

```mermaid
flowchart TB
    sc["grpc.server.connection"] --> s1["grpc.server call span"]
    s1 --> h["your handler's events and spans"]
    c1["grpc.client call span"] --> r["response head arrives"]
    cc["grpc.client.connection"] --> ev["connection events"]
```

A server handler runs inside its call's span, so whatever it logs nests under the call, also when [slot routing](../slot-routing/SKILL.md) runs it on another slot; a server call span is a child of its connection's span (the accepting slot's, for a handed-over call). On the client, a generated client runs the call in its span until the response head arrives; a response stream is read outside it, and the span closes when the call is dropped.

## Subscribing

Install any `tracing` subscriber in your binary, for example `tracing-subscriber` with its `env-filter` feature:

```rust
#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("info,grpc_compio=debug")
        .init();
    // ...build and serve
    Ok(())
}
```

`RUST_LOG=grpc_compio=debug` style filters work the same way with `EnvFilter::from_default_env()`.

## Per-call hooks

For your own per-call metrics, a server takes a `CallObserver` (`grpc_compio::service`). Its sync hooks run inline on the call's slot, so they should only record:

```mermaid
sequenceDiagram
    participant S as Server
    participant O as CallObserver
    participant P as CallSpan
    S->>O: on_start with CallInfo
    O-->>S: a CallSpan for this call
    S->>P: on_message_received, on_message_sent
    S->>P: on_end with Status and elapsed
```

`CallInfo` gives `path()`, `metadata()`, `remote_addr()` and `call_type()`. Set one with `Server::builder().observer(my_observer)`. A client takes the same trait: `channel.observer(my_observer)`, or `endpoint.observer(..)` for every channel made from an endpoint; `CallInfo::is_client()` tells the sides apart.

## OpenTelemetry metrics: grpc-compio-otel

`grpc-compio-otel` records [gRFC A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md) metrics with the names grpc-go and gRPC C++ use:

```rust
use grpc_compio_otel::OtelObserver;

let provider = opentelemetry::global::meter_provider();
let server = Server::builder().observer(OtelObserver::new(&*provider));
let channel = channel.observer(OtelObserver::client(&*provider, "dns:///[::1]:50051"));
let client = GreeterClient::new(channel);
```

The instruments, their attributes and how sizes and attempts are counted are in [observability](../observability/SKILL.md), with channelz, call logs and ORCA.

## OpenTelemetry tracing: grpc-compio-otel

To export A72 traces, bridge the `tracing` spans to OpenTelemetry with [`tracing-opentelemetry`](https://docs.rs/tracing-opentelemetry) (0.34, for opentelemetry 0.33), and link the two sides of each call with `OtelPropagator`:

```rust
use grpc_compio_otel::OtelPropagator;
use opentelemetry::trace::TracerProvider as _;
use tracing_subscriber::layer::SubscriberExt;

let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
    .with_batch_exporter(exporter) // OTLP, Jaeger, ...
    .build();
let subscriber = tracing_subscriber::registry()
    .with(tracing_subscriber::EnvFilter::new("info,grpc_compio=debug"))
    .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("my-service")));
tracing::subscriber::set_global_default(subscriber)?;

// Clients send each attempt's context; servers parent their call spans on it.
let endpoint = Endpoint::from_static("http://[::1]:50051").trace_propagator(OtelPropagator::new());
let server = Server::builder().trace_propagator(OtelPropagator::new());
```

`OtelPropagator::new()` sends W3C `traceparent` (and `tracestate`); `.grpc_trace_bin(true)` adds gRPC's binary header for older gRPC Java, Go and C++ peers. A server reads `traceparent` first, then `grpc-trace-bin`. Without the OpenTelemetry layer the propagator sends nothing. Your own `TracePropagator` (`grpc_compio::service`) can carry any other format.
