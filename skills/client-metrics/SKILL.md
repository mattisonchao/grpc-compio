---
name: client-metrics
description: Record per-call client metrics (calls started, messages sent and received, calls handled by status code, call latency) with a CallObserver set on the channel, the same trait a server's observer uses. The example produces go-grpc-prometheus's grpc_client_* metrics. Use when a grpc-compio client needs Prometheus-style call metrics, or metrics a team already has dashboards for.
---

# Client metrics

A client takes a `CallObserver`, the same trait a server does (see [interceptors-and-observers](../interceptors-and-observers/SKILL.md)): `channel.observer(o)` on one channel, or `endpoint.observer(o)` (a `Send` observer) on every channel made from an endpoint. Observers add up, and the channel stays a `Channel`.

```mermaid
sequenceDiagram
    participant App as Generated client (Grpc)
    participant Ch as Channel
    participant O as Your observer
    App->>Ch: call(path, request)
    Ch->>O: on_start(CallInfo): path, metadata, call_type
    Note over Ch: interceptors, pick, the stream opens
    Ch->>O: span: each message sent and received, headers, trailers
    Ch->>O: span: on_end(status, elapsed)
```

| What | From |
|---|---|
| The call's method | `CallInfo::path()`, as `/package.Service/Method` |
| Its kind (unary, client, server or bidi streaming) | `CallInfo::call_type()`, for calls a generated client makes |
| Each request message sent, each response message received | `CallSpan::on_request_message`, `on_response_message` (plain bytes); also `on_request_end`, `on_response_headers`, `on_response_trailers` |
| Message sizes on the wire | `on_message_sent_bytes`, `on_message_received_bytes` |
| Each retry or hedge attempt, and what they came to | `on_attempt_end`, `on_transparent_retry`, `on_retry_stats` |
| The end, with the status the caller gets | `on_end(status, elapsed)`: once per call, also for a call that never reached a server, and `Cancelled` if the caller drops it |

`on_request_message` counts each message the application sent once, even when a retry replays it; `on_message_sent_bytes` reports what went on the wire, replays included.

## go-grpc-prometheus's metrics

The example in this folder, `skill-client-metrics`, records [go-grpc-prometheus](https://github.com/grpc-ecosystem/go-grpc-prometheus)'s client metrics, so existing dashboards and alerts keep working:

```rust
use skill_client_metrics::ClientMetrics;

let metrics = ClientMetrics::new(); // per slot
let client = MyServiceClient::new(channel.observer(metrics.clone()));
// ... serve metrics.render() on /metrics
```

| Metric | Kind | Recorded |
|---|---|---|
| `grpc_client_started_total` | counter | `on_start` |
| `grpc_client_msg_sent_total` | counter | `CallSpan::on_request_message` |
| `grpc_client_msg_received_total` | counter | `CallSpan::on_response_message` |
| `grpc_client_handled_total` (+ `grpc_code`) | counter | `on_end`, with the code as grpc-go spells it (`OK`, `Canceled`, `NotFound`, ...) |
| `grpc_client_handling_seconds` | histogram | `on_end`, the time since the call was made |

All carry `grpc_type` (`unary`, `client_stream`, `server_stream`, `bidi_stream`), `grpc_service` and `grpc_method`; a call not made by a generated client has `grpc_type="unknown"`. A call that fails before it opens (no connection, say) counts as started and handled.

The example keeps its counters in a plain per-slot store and renders the Prometheus text format itself, to stay free of a metrics library. With one, record into its counters and histograms at the same points: the hooks run inline on the call's slot, so a recorder should only record.

The whole observer is `src/lib.rs`; `tests/metrics.rs` runs each kind of call against it, on compio and on compio-sim:

```sh
cargo test -p skill-client-metrics
```

## See also

- [observability](../observability/SKILL.md): OpenTelemetry metrics (gRFC A66 names), built on the same observer.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): `CallObserver` on the server, and interceptors to change calls.
- API: [`grpc_compio::service::CallObserver`](https://docs.rs/grpc-compio/latest/grpc_compio/service/trait.CallObserver.html), [`Channel::observer`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.Channel.html#method.observer).
