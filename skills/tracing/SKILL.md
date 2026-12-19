---
name: tracing
description: See what grpc-compio logs through the tracing crate, subscribe to it, hook your own per-call telemetry with call observers, and record gRFC A66 OpenTelemetry metrics with grpc-compio-otel. Use when adding logs, metrics or tracing to a grpc-compio service.
---

# Tracing and metrics

## What grpc-compio emits

grpc-compio logs through the [`tracing`](https://docs.rs/tracing) crate. Today it emits **events only, no spans**, almost all at `debug`, about connections rather than individual calls. Each event's target is its module path.

| Target | Level | Message | Fields |
|---|---|---|---|
| `grpc_compio::transport::driver` | debug | `accept failed, retrying` | `error` |
| `grpc_compio::transport::driver` | debug | `TLS handshake failed` | `remote`, `error` |
| `grpc_compio::transport::driver` | debug | `no TLS handshake in time` | `remote` |
| `grpc_compio::transport::driver` | debug | `HTTP/2 handshake failed` | `remote`, `error` |
| `grpc_compio::transport::driver` | debug | `connection failed` | `remote`, `error` |
| `grpc_compio::transport::driver` | debug | `draining connection` | `remote`, `reason` |
| `grpc_compio::transport::driver` | debug | `closing connection` | `remote`, `reason` |
| `grpc_compio::transport::http3::server` | debug | `HTTP/3 handshake failed`, `no HTTP/3 handshake in time`, `HTTP/3 GOAWAY failed`, `HTTP/3 connection ended`, `bad HTTP/3 request` | `remote`, `error` |
| `grpc_compio::transport::unix` | debug | `replaced a stale socket file` | `path` |
| `grpc_compio::client::http2` | debug | `HTTP/2 client connection ended` | `error` |
| `grpc_compio::client::http3` | debug | `HTTP/3 client connection failed` | `error` |
| `grpc_compio::client::channel` | debug | `the connection went away; picking again` | `status` |
| `grpc_compio::client::call` | debug | `the server refused the stream; opening it again` | `status` |
| `grpc_compio::rt::real` | debug | `cannot set TCP_NODELAY` | `error` |
| `grpc_compio::status` | warn | `grpc-message is not valid UTF-8 once decoded: ...` | none |
| `grpc_compio::status` | debug | bad `grpc-status-details-bin`, or a status that can't be encoded as headers | none |
| `grpc_compio::status` | trace | `unparseable grpc-status` | `value` |

A failed TLS handshake is `debug`, not a warning: scanners and broken clients are not the server's problem.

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

`RUST_LOG=grpc_compio::transport=debug` style filters work the same way with `EnvFilter::from_default_env()`.

## Per-call hooks

For per-call logs, spans or metrics, a server takes a `CallObserver` (`grpc_compio::service`). Its sync hooks run inline on the call's core, so they should only record:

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

Tracing spans (OpenTelemetry or `tracing`) per call are planned.
