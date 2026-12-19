---
name: client-metrics
description: Record per-call client metrics (calls started, messages sent and received, calls handled by status code, call latency) by wrapping a channel and using ClientStream's tap and end hooks, with the request's CallType for the call kind. The example produces go-grpc-prometheus's grpc_client_* metrics. Use when a grpc-compio client needs Prometheus-style call metrics, or metrics a team already has dashboards for.
---

# Client metrics

A server takes a `CallObserver` (see [interceptors-and-observers](../interceptors-and-observers/SKILL.md)). A client gets the same view by **wrapping its channel**: a `GrpcService` sees every call open, and the `ClientStream` it returns has hooks for the rest of the call.

```mermaid
sequenceDiagram
    participant App as Generated client (Grpc)
    participant W as Your wrapper (GrpcService)
    participant Ch as Channel
    App->>W: call(path, request with CallType in extensions)
    W->>W: started += 1, note the time
    W->>Ch: call(path, request)
    Ch-->>W: ClientStream
    W->>W: stream.tap(...), stream.on_end(...)
    Note over W: tap: each message sent and received
    Note over W: on_end: the status, and the time since the start
```

| What | From |
|---|---|
| The call's method | `path`, as `/package.Service/Method` |
| Its kind (unary, client, server or bidi streaming) | `request.extensions().get::<grpc_compio::service::CallType>()`, set by `Grpc` (generated clients) |
| Each request message sent, each response message received | a `client::CallTap` set with `stream.tap(..)`: `on_message_sent`, `on_message_received`; also `on_headers`, `on_half_close`, `on_trailers` |
| The end, with the status the caller gets | `stream.on_end(\|status\| ..)`: once per call, `Cancelled` if the caller drops it |
| Message sizes on the wire, and each retry or hedge attempt | `stream.on_event(\|event\| ..)`: `CallEvent::MessageSent`, `MessageReceived`, `AttemptEnded` |

A tap counts each message the application sent once, even when a retry replays it; `on_event` reports what went on the wire, replays included.

## go-grpc-prometheus's metrics

The example in this folder, `skill-client-metrics`, records [go-grpc-prometheus](https://github.com/grpc-ecosystem/go-grpc-prometheus)'s client metrics, so existing dashboards and alerts keep working:

```rust
use skill_client_metrics::ClientMetrics;

let metrics = ClientMetrics::new(); // per core
let client = MyServiceClient::new(metrics.channel(channel));
// ... serve metrics.render() on /metrics
```

| Metric | Kind | Recorded |
|---|---|---|
| `grpc_client_started_total` | counter | when the call opens |
| `grpc_client_msg_sent_total` | counter | `CallTap::on_message_sent` |
| `grpc_client_msg_received_total` | counter | `CallTap::on_message_received` |
| `grpc_client_handled_total` (+ `grpc_code`) | counter | `on_end`, with the code as grpc-go spells it (`OK`, `Canceled`, `NotFound`, ...) |
| `grpc_client_handling_seconds` | histogram | `on_end`, the time since the call opened |

All carry `grpc_type` (`unary`, `client_stream`, `server_stream`, `bidi_stream`), `grpc_service` and `grpc_method`. A call that fails before it opens (no connection, say) counts as started and handled.

The example keeps its counters in a plain per-core store and renders the Prometheus text format itself, to stay free of a metrics library. With one, record into its counters and histograms at the same points: the hooks run inline on the call's core, so a recorder should only record.

The whole wrapper is `src/lib.rs`; `tests/metrics.rs` runs each kind of call against it, on compio and the simulator:

```sh
cargo test -p skill-client-metrics
```

## See also

- [observability](../observability/SKILL.md): OpenTelemetry metrics (gRFC A66 names) with `OtelChannel`, built on the same hooks.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): the server side, `CallObserver`.
- API: [`grpc_compio::client::CallTap`](https://docs.rs/grpc-compio/latest/grpc_compio/client/trait.CallTap.html), [`ClientStream`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.ClientStream.html).
