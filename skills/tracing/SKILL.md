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

`CallInfo` gives `method()`, `metadata()`, `peer()` and `call_type()`. Set one with `Server::builder().observer(my_observer)`. On a client, `ClientStream::on_end(f)` runs `f` with a call's final status.

## OpenTelemetry metrics: grpc-compio-otel

`grpc-compio-otel` records [gRFC A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md) metrics with the names grpc-go and gRPC C++ use. It lives in the repository and is not published on crates.io yet.

```rust
use grpc_compio_otel::{OtelChannel, OtelObserver};

let meter = opentelemetry::global::meter("grpc-compio");

// Server: one observer per core.
let server = Server::builder().observer(OtelObserver::new(&meter));

// Client: wrap the channel; generated clients take it as their transport.
let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
let client = GreeterClient::new(OtelChannel::new(channel, &meter, "dns:///[::1]:50051"));
```

| Instrument | Kind | Unit | Attributes |
|---|---|---|---|
| `grpc.server.call.started` | counter | `{call}` | `grpc.method` |
| `grpc.server.call.duration` | histogram | `s` | `grpc.method`, `grpc.status` |
| `grpc.server.call.sent_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.status` |
| `grpc.server.call.rcvd_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.status` |
| `grpc.client.attempt.started` | counter | `{attempt}` | `grpc.method`, `grpc.target` |
| `grpc.client.attempt.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |
| `grpc.client.call.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |

- `grpc.method` is `package.Service/Method`; each core keeps up to 1024 names, then records `other`. `grpc.status` is the code name (`OK`, `DEADLINE_EXCEEDED`), or `CANCELLED` when the peer reset or the caller dropped the call.
- Histograms use A66's bucket boundaries.
- The two server size histograms record **message counts, not bytes**, for now: observer hooks don't carry message sizes yet.
- A client makes one attempt per call, so each call records one attempt with the call's duration.
- Both types are `!Send`: build one per core from a `Meter` shared by all cores.

