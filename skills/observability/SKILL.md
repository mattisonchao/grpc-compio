---
name: observability
description: Watch grpc-compio services in production - OpenTelemetry metrics (gRFCs A66, A78 and A96) with grpc-compio-otel, live channel and server state with channelz and the admin services, binary logs (gRFC A16) and structured call logs with grpc-compio-logging, and backend load reports (ORCA) with grpc-compio-orca. Use when adding metrics, debugging endpoints, call logs or load reporting.
---

# Observability

| Need | Crate | Hooks into |
|---|---|---|
| Metrics: call counts, latency, message sizes | `grpc-compio-otel` | server observer, channel wrapper |
| What is connected right now, and why it failed | `grpc-compio-channelz` (+ `grpc_compio::channelz`) | server and endpoint |
| A record of every call's headers and messages | `grpc-compio-logging` | server observer, channel wrapper |
| Backends telling clients how loaded they are | `grpc-compio-orca` | service wrapper, OOB service, client wrapper |

Spans and events for logs are in [tracing](../tracing/SKILL.md).

```mermaid
flowchart LR
    subgraph server["server (per core)"]
      obs["observer: OtelObserver or a log"] --> h["handler"]
      cz["channelz counters"]
      orca["BackendMetrics: load in trailers"]
    end
    subgraph client["client (per core)"]
      w["observers: OtelObserver, CallLog, BinaryLog; layers: LoadReportLayer"] --> ch["Channel"]
    end
    ch -- "calls" --> obs
    admin["admin port: Channelz service"] -.-> cz
```

Observers add up: each `observer(..)` on a server, a channel or an endpoint sees every call, in the order they were added. A client takes the same `CallObserver` as a server (`channel.observer(..)`, or `endpoint.observer(..)` for a `Send` one). Client layers (`channel.layer(..)`) stack the same way, and the client type stays `FooClient<Channel>`.

## OpenTelemetry metrics

```rust
use grpc_compio_otel::OtelObserver;

let meter = opentelemetry::global::meter("grpc-compio"); // shared by all cores
let server = Server::builder().observer(OtelObserver::new(&meter));
let channel = channel.observer(OtelObserver::client(&meter, "dns:///greeter:50051"));
let client = GreeterClient::new(channel);
```

| Instrument | Kind | Unit | Attributes |
|---|---|---|---|
| `grpc.server.call.started` | counter | `{call}` | `grpc.method` |
| `grpc.server.call.duration` | histogram | `s` | `grpc.method`, `grpc.status` |
| `grpc.server.call.sent_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.status` |
| `grpc.server.call.rcvd_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.status` |
| `grpc.client.attempt.started` | counter | `{attempt}` | `grpc.method`, `grpc.target` |
| `grpc.client.attempt.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |
| `grpc.client.attempt.sent_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.target`, `grpc.status` |
| `grpc.client.attempt.rcvd_total_compressed_message_size` | histogram | `By` | `grpc.method`, `grpc.target`, `grpc.status` |
| `grpc.client.call.duration` | histogram | `s` | `grpc.method`, `grpc.target`, `grpc.status` |

- **`grpc.method`** is `package.Service/Method`. Methods the server doesn't serve and generic client calls are recorded as `other`, unless `.record_all_methods(true)` is set. Each core keeps up to 1024 names, then uses `other`.
- **`grpc.status`** is the code's name, or `CANCELLED` for calls reset or dropped first.
- **`grpc.target`** is the target you pass to `OtelObserver::client`. A target without a scheme gets `dns:///`.
- **Sizes** are bytes on the wire (compressed, without the 5-byte prefix).
- **Attempts.** Each retry or hedge is an attempt, and so is a transparent retry.
- **Retry metrics (gRFC A96).** Off by default, as A96 marks them experimental. Turn them on by name:

  ```rust
  let otel = OtelObserver::client(&meter, "dns:///greeter:50051").enable_metrics([
      "grpc.client.call.retries",             // {retry}, recorded only when above 0
      "grpc.client.call.transparent_retries", // {transparent_retry}, only when above 0
      "grpc.client.call.hedges",              // {hedge}, only when above 0
      "grpc.client.call.retry_delay",         // s, every call: time with no attempt in flight
  ]);
  let channel = channel.observer(otel);
  ```

  Each is a histogram recorded once per call, as it ends, with `grpc.method` and `grpc.target`. Without the OTel crate, your own client `CallObserver` gets the same numbers from `CallSpan::on_retry_stats`.
- **Overload protection.** `OtelObserver` also counts what [overload protection](../server/SKILL.md#overload-protection) did, outside A66 and without attributes: `grpc_compio.server.connection.refused` (`{connection}`), `grpc_compio.server.call.queued`, `grpc_compio.server.call.shed`, `grpc_compio.server.call.over_memory_budget` and `grpc_compio.server.call.queued_cancelled` (a queued call the client cancelled before it started) (`{call}`). A shed call (or one failed past the memory budget) is also an ordinary A66 call with `grpc.status` `RESOURCE_EXHAUSTED`.
- **Per core.** `OtelObserver` is `!Send`: build one per core, for the server and for each channel.

### Load-balancing, subchannel and xDS client metrics (gRFC A78, A91, A94)

Policies and the xDS client record outside calls, through one `OtelMetrics` shared by every core. Each metric is experimental, so off until enabled by name:

```rust
use std::sync::Arc;

use grpc_compio_otel::OtelMetrics;

let metrics = Arc::new(
    OtelMetrics::builder()
        .enable_metrics(["grpc.lb.pick_first.disconnections", "grpc.lb.wrr.rr_fallback"])
        .optional_labels(["grpc.lb.locality"])
        .build(&meter),
);
let endpoint = Endpoint::from_static("http://greeter:50051").metrics_recorder(metrics.clone());
let xds = XdsClient::builder(bootstrap).metrics_recorder(metrics, "xds:///greeter").build();
let channel = channel.observer(
    OtelObserver::client(&meter, "xds:///greeter").optional_labels(["grpc.lb.locality"]),
);
```

| Metrics | Recorded by | Labels |
|---|---|---|
| `grpc.subchannel.{connection_attempts_succeeded, connection_attempts_failed}` | every subchannel, whatever the policy | `grpc.target`, optional `grpc.lb.backend_service`, `grpc.lb.locality` |
| `grpc.subchannel.open_connections` (up/down counter) | every subchannel | the same, and optional `grpc.security_level` (`none`, `privacy_and_integrity`) |
| `grpc.subchannel.disconnections` | every subchannel, as an open connection ends | the same, and optional `grpc.disconnect_error` (`GOAWAY NO_ERROR`, `subchannel shutdown`, `connection reset`, `connection timed out`, `connection aborted`, `socket error`, `unknown`) |
| `grpc.lb.pick_first.{disconnections, connection_attempts_succeeded, connection_attempts_failed}` | pick_first (deprecated by A94's `grpc.subchannel.*`; still recorded) | `grpc.target` |
| `grpc.lb.outlier_detection.ejections_enforced`, `ejections_unenforced` | outlier_detection, at each ejection sweep | `grpc.target`, `grpc.lb.outlier_detection.detection_method`, `grpc.lb.outlier_detection.unenforced_reason` (unenforced only), optional `grpc.lb.backend_service` |
| `grpc.client.tls.handshakes`, `grpc.server.tls.handshakes` | each TLS handshake: a channel's connections (`Endpoint::metrics_recorder`), a server's (`Server::builder().metrics_recorder`) | `grpc.tls.handshake.result` (`SUCCESS`, or why it failed), `grpc.target` on the client; optional `grpc.tls.handshake.resumed`, and `grpc.lb.locality`, `grpc.lb.backend_service` on the client |
| `grpc.tcp.{connections_created, connection_count (up/down), syscall_reads, read_size, syscall_writes, write_size}`; on Linux `grpc.tcp.{min_rtt, delivery_rate, packets_sent, packets_retransmitted, packets_spurious_retransmitted, recurring_retransmits, bytes_sent, bytes_retransmitted}` | each TCP connection a channel dials or a server accepts | optional `network.local.address`, `network.local.port`, `network.peer.address`, `network.peer.port` (no `grpc.target`) |
| `grpc.lb.wrr.{rr_fallback, endpoint_weight_not_yet_usable, endpoint_weight_stale}`, `grpc.lb.wrr.endpoint_weights` (histogram) | weighted_round_robin, at each scheduler update | `grpc.target`, optional `grpc.lb.locality`, `grpc.lb.backend_service` |
| `grpc.xds_client.{connected (callback gauge), server_failure, resource_updates_valid, resource_updates_invalid}` | the xDS client | `grpc.target`, `grpc.xds.server`, and `grpc.xds.resource_type` for updates |
| `grpc.xds_client.resources` (callback gauge) | the xDS client | `grpc.target`, `grpc.xds.authority`, `grpc.xds.cache_state`, `grpc.xds.resource_type` |

- **`grpc.target`** is the endpoint's `metrics_target`: by default the target given to `Channel::from_target`, else the endpoint's URI. Set it to `xds:///service` for an xDS channel, and give a server's xDS client `#server`.
- **`grpc.lb.locality`** is `{region=.., zone=.., sub_zone=..}` under xDS, or empty. With `OtelObserver::optional_labels`, the attempt duration and size histograms carry it too, and `grpc.lb.backend_service` (gRFC A89) the same way.
- **`grpc.lb.backend_service`** is the xDS cluster calls go to, or empty (gRFC A89). With `OtelObserver::optional_labels`, the attempt metrics carry it too.
- **`grpc.client.call.custom`** (gRFC A108) is a label of your own per call: put `grpc_compio::client::TelemetryLabel::new("checkout")` in the request's extensions, and `OtelObserver::optional_labels(["grpc.client.call.custom"])` puts it on every client call, attempt and retry metric (empty for a call without one).
- **TCP metrics** (gRFC A80) on Linux come from `TCP_INFO`, sampled about every 5 minutes when the connection reads or writes, and once when it closes: a connection with no I/O at all is sampled only at close. Elsewhere, and under compio-sim, only the connection, read and write metrics are recorded.
- **Gauges per core.** The xDS client's gauges are callback gauges (gRFC A79), read when the meter collects; each core's client reports its own view.
- **Other plugins.** Any `grpc_compio::metrics::MetricsRecorder` works; `grpc_compio::metrics::registry()` lists every metric with its unit and labels. A component can add its own metric with `metrics::register_metric` before plugins are built, and `metrics::register_recorder` gives every channel a recorder (`is_enabled_for_channel` picks which).

## Channelz and the admin services

Channelz keeps live counters for servers, channels, subchannels and sockets, and serves them as the `grpc.channelz.v1.Channelz` service.

```rust
use grpc_compio::channelz::Channelz;
use grpc_compio_channelz::admin::AdminServices;

let channelz = Channelz::new(); // Send + Sync: one registry shared by every core

// Per core: register this server, and serve channelz beside your services.
AdminServices::new(&channelz)
    .add_to(Server::builder())
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve(addr)
    .await?;

// Clients register their channels too.
let channel = Endpoint::from_static("http://[::1]:50051").channelz(&channelz).connect_lazy();
```

- **What is recorded.** Nothing is counted unless the server (`Server::channelz`) or endpoint (`Endpoint::channelz`) is registered. `AdminServices::add_to` registers the server for you.
- **What it shows:**
  - servers per core, with call counts and listen sockets;
  - channels with their state, call counts and a trace of the last 32 events;
  - one subchannel per address;
  - each socket's addresses, TLS session and certificates, streams, messages, keep-alives and GOAWAY.
- **Paging.** Lists come in pages of `max_results`, 100 by default. An unknown id returns `NOT_FOUND`.
- **More admin services.** `AdminServices::add_service(service)` adds services such as CSDS; `names()` lists what is served. Read it with `grpcdebug` or any channelz client.

## Binary logs and call logs

`grpc-compio-logging` logs each call as events: client header, client messages, half-close, server header, server messages, then a trailer (with the status), or a cancel. Both loggers are observers, on a server or on a channel.

**Binary logs** (gRFC A16) write `grpc.binarylog.v1.GrpcLogEntry` records, picked by the `GRPC_BINARY_LOG_FILTER` syntax:

```rust
use grpc_compio_logging::binarylog::{BinaryLog, FileSink, Filter};

let sink = FileSink::create("/var/log/grpc.binlog")?; // clones share the file across cores
let filter = Filter::from_env()?.unwrap_or_default(); // GRPC_BINARY_LOG_FILTER
let log = BinaryLog::new(filter, sink.clone());       // per core
let server = Server::builder().observer(log.clone());
let client = GreeterClient::new(channel.observer(log.clone()));
```

| Filter | Logs |
|---|---|
| `*` | every method, in full |
| `pkg.Svc/*{h:256;m:1024}` | every method of `pkg.Svc`: first 256 header bytes, first 1024 message bytes |
| `pkg.Svc/Get{m}`, `-pkg.Svc/Secret` | full messages without headers; not that method |

- **Precedence.** A method's own pattern beats its service's, which beats `*`.
- **Entries.** Each call has one `call_id`, with `sequence_id_within_call` counting from 1. Server entries carry the client's address and the authority.
- **Messages** are logged uncompressed.
- **Metadata** leaves out what gRPC and the transport handle (`grpc-*` except `grpc-trace-bin`, `content-type`, `user-agent`, `te`).
- **Reading a log.** `FileSink` writes each entry as a 4-byte length and the encoded entry; `read_entries` reads them back. `flush()` writes out the buffer and reports the first failed write.
- **Other sinks.** Implement `Sink` for anything else.

**Call logs** (gRPC observability logging) are structured entries with rules per method and event:

```rust
use grpc_compio_logging::calllog::{CallLog, Config, LogEntry};

let config = Config::from_json(r#"{
  "server_rpc_events": [
    {"methods": ["pkg.Svc/Secret"], "exclude": true},
    {"methods": ["*"], "max_metadata_bytes": 4096, "max_message_bytes": 256,
     "events": ["CLIENT_HEADER", "SERVER_TRAILER"]}
  ],
  "client_rpc_events": [{"methods": ["pkg.Svc/*"]}]
}"#)?;
let log = CallLog::new(config, |entry: LogEntry| println!("{}", entry.to_json()));
```

- **Rules.** The first rule whose `methods` match decides: excluded, or which `events` (all by default) and how many metadata and message bytes to keep (0 by default).
- **Sinks.** Any `Fn(LogEntry)` is a sink. `LogEntry::to_json()` uses the field names of gRPC observability logs (`callId`, `sequenceId`, `type`, `payload`, ...).

## ORCA load reports

A backend reports its load: per call in a trailer, or out of band on a stream. Clients, and load-balancing policies such as weighted round robin, read the reports.

```rust
use std::time::Duration;

use grpc_compio_orca::{BackendMetrics, CallMetricRecorder, OrcaService, ServerMetricRecorder};

// Server, per core. One ServerMetricRecorder (Send + Sync) can feed every core.
Server::builder()
    .add_service(BackendMetrics::new(GreeterServer::new(greeter)).server_metrics(&server_metrics))
    .add_service(OrcaService::new(&server_metrics).min_report_interval(Duration::from_secs(10)).into_server())
    .serve(addr)
    .await?;

// In a handler: record this call's cost.
if let Some(metrics) = CallMetricRecorder::from_request(&request) {
    metrics.record_cpu_utilization(0.42).record_request_cost("db_reads", 3.0);
}
```

```rust
use grpc_compio_orca::client::{LoadReportLayer, OobWatcher};

// Per-call reports, from each call's trailers.
let channel = channel.layer(LoadReportLayer::new(|report| println!("cpu {}", report.cpu_utilization)));

// Out-of-band reports, on a stream; dropping the listener stops them.
let watcher = OobWatcher::new(backend_channel);
let _listener = watcher.register(Duration::from_secs(10), |report| println!("oob cpu {}", report.cpu_utilization));
```

**Per-call reports** go in the `endpoint-load-metrics-bin` trailer:
- They are sent on success and on failure, and left out when nothing was recorded.
- Server-wide values fill in what the call didn't record.

**Value ranges.** Values out of range are ignored:
- memory and named utilizations must be in 0 to 1;
- CPU, application utilization, QPS and EPS must be 0 or more.

**Out-of-band reports** stream once per interval:
- The server sends at most once per `min_report_interval` (30 s by default).
- The watcher asks for the shortest interval any listener wants.
- After a failure it reconnects with backoff (1 s, ×1.6, up to 2 minutes). It stops on `UNIMPLEMENTED`.

**Reading one report yourself.** `load_report(&metadata)` reads a report from trailers or a `Status`.

## See also

- [tracing](../tracing/SKILL.md): spans and events, and your own `CallObserver`.
- API: [`grpc_compio_otel`](https://docs.rs/grpc-compio-otel), [`grpc_compio_channelz`](https://docs.rs/grpc-compio-channelz), [`grpc_compio_logging`](https://docs.rs/grpc-compio-logging), [`grpc_compio_orca`](https://docs.rs/grpc-compio-orca).
