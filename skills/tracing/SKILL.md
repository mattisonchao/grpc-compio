---
name: tracing
description: See the tracing spans and events grpc-compio emits for calls and connections, subscribe to them, hook your own per-call telemetry with call observers, and record gRFC A66 OpenTelemetry metrics with grpc-compio-otel. Use when adding logs, metrics or tracing to a grpc-compio service.
---

# Tracing and metrics

## Spans and events

grpc-compio reports every call and connection as [`tracing`](https://docs.rs/tracing) spans, with events inside them, all under the `grpc_compio` target. With no subscriber, or with their level off, they cost one check per call; a disabled call span doesn't even read the clock.

| Span | Level | Fields |
|---|---|---|
| `grpc.server` | `INFO` | `rpc.service`, `rpc.method`, `rpc.call_type`, `peer`, then `grpc.code`, `duration_us` |
| `grpc.client` | `INFO` | `rpc.service`, `rpc.method`, `rpc.call_type`, `target`, `peer`, then `grpc.code`, `duration_us` |
| `grpc.server.connection` | `DEBUG` | `peer`, `local` |
| `grpc.client.connection` | `DEBUG` | `target`, then `peer` |

- `rpc.service` and `rpc.method` split the path `/package.Service/Method`; `rpc.call_type` is `unary`, `client_streaming`, `server_streaming`, `bidi_streaming` or `unknown`.
- When a call ends, `grpc.code` gets the status code's name (such as `DeadlineExceeded`) and `duration_us` its duration; on the server it counts from when the request head arrived, as the deadline does. Deadlines, cancellations and client resets are recorded too. A failed call also logs a `DEBUG` event `call failed` with `grpc.code` and `grpc.message`.
- Connection spans hold `DEBUG` events: on the server `connection accepted`, the TLS and HTTP/2 handshake results, `sending GOAWAY` and `connection closed` (with `reason`); on the client `connecting`, `connect attempt failed`, `connected`, the handshakes, `received GOAWAY`, `closing connection`, `connection closed` and `connect failed`.

```mermaid
flowchart TB
    sc["grpc.server.connection"] --> s1["grpc.server call span"]
    s1 --> h["your handler's events and spans"]
    c1["grpc.client call span"] --> r["response head arrives"]
    cc["grpc.client.connection"] --> ev["connection events"]
```

A server handler runs inside its call's span, so whatever it logs nests under the call, also when [core routing](../core-routing/SKILL.md) runs it on another core; a server call span is a child of its connection's span (the accepting core's, for a handed-over call). On the client, a generated client runs the call in its span until the response head arrives; a response stream is read outside it, and the span closes when the call is dropped.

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

For your own per-call metrics, a server takes a `CallObserver` (`grpc_compio::service`). Its sync hooks run inline on the call's core, so they should only record:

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

let meter = opentelemetry::global::meter("grpc-compio");
let server = Server::builder().observer(OtelObserver::new(&meter));
let channel = channel.observer(OtelObserver::client(&meter, "dns:///[::1]:50051"));
let client = GreeterClient::new(channel);
```

The instruments, their attributes and how sizes and attempts are counted are in [observability](../observability/SKILL.md), with channelz, call logs and ORCA.
