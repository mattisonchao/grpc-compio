---
name: observability
description: Watch grpc-compio services in production - OpenTelemetry metrics (gRFCs A66, A78 and A96) with grpc-compio-otel, live channel and server state with channelz and the admin services, binary logs (gRFC A16) and structured call logs with grpc-compio-logging, and backend load reports (ORCA) with grpc-compio-orca. Use when adding metrics, debugging endpoints, call logs or load reporting.
---

# Observability

| Need | Crate | Hooks into |
|---|---|---|
| Metrics: call counts, latency, message sizes | `grpc-compio-otel` | server observer, channel wrapper |
| What is connected right now, and why it failed | `grpc-compio-channelz` (+ `grpc_compio::channelz`) | server and endpoint |
| A record of every call's headers and messages, as `tracing` events | `grpc-compio-logging` | server observer, channel observer |
| Backends telling clients how loaded they are | `grpc-compio-orca` | service wrapper, OOB service, client wrapper |

Spans and events for logs are in [tracing](../tracing/SKILL.md).

```mermaid
flowchart LR
    subgraph server["server (per slot)"]
      obs["observer: OtelObserver or a log"] --> h["handler"]
      cz["channelz counters"]
      orca["BackendMetrics: load in trailers"]
    end
    subgraph client["client (per slot)"]
      w["observers: OtelObserver, CallLog, BinaryLog; interceptors: LoadReportInterceptor"] --> ch["Channel"]
    end
    ch -- "calls" --> obs
    admin["admin port: Channelz service"] -.-> cz
```

Observers add up: each `observer(..)` on a server, a channel or an endpoint sees every call, in the order they were added. A client takes the same `CallObserver` as a server (`channel.observer(..)`, or `endpoint.observer(..)` for a `Send` one). Client interceptors (`channel.interceptor(..)`) stack the same way, and the client type stays `FooClient<Channel>`.

## OpenTelemetry metrics

> **The histograms need an OpenTelemetry SDK with `MetricProducer`.** grpc-compio-otel records the call metrics through [nanometer](https://docs.rs/nanometer): per slot, no lock and no allocation per call. Its counters export through any SDK; its histograms (durations, sizes, retry counts) only when the app registers `nanometer::Producer` with its reader, which needs the patched SDK (opentelemetry-rust#3802; [the crate docs](https://docs.rs/grpc-compio-otel) show the `[patch.crates-io]` lines). With the official SDK alone you get the counters only, so no call times, no sizes, and **no status of calls**: A66 puts `grpc.status` on the histograms only. grpc-compio-otel needs Rust 1.99 and `opentelemetry` 0.33.1 exactly.

```rust
use grpc_compio_otel::OtelObserver;

// One provider for every observer of the process: nanometer's metrics are
// process-wide and export through the provider that made them first.
let provider = opentelemetry::global::meter_provider();
let server = Server::builder().observer(OtelObserver::new(&*provider));
let channel = channel.observer(OtelObserver::client(&*provider, "dns:///greeter:50051"));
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

- **`grpc.method`** is `package.Service/Method`. Methods the server doesn't serve and generic client calls are recorded as `other`, unless `.record_all_methods(true)` is set. Each slot keeps up to 1024 names, then uses `other`.
- **`grpc.status`** is the code's name, or `CANCELLED` for calls reset or dropped first.
- **`grpc.target`** is the target you pass to `OtelObserver::client`. A target without a scheme gets `dns:///`.
- **Sizes** are bytes on the wire (compressed, without the 5-byte prefix).
- **Attempts.** Each retry or hedge is an attempt, and so is a transparent retry.
- **Durations** have nanometer's fixed latency buckets (five per decade from 100 ns to 63 s), not A66's; sizes and retry counts keep A66's and A96's. They are what grpc-compio measures with its own clock.
- **Bounded series.** Each observer (one per slot) keeps at most 1024 values of each label and 1024 series of each metric, and the process makes at most 2000 series of each metric across all its observers, the overflow series included (nanometer keeps a series for good); past that a call is counted in a series labelled `otel.metric.overflow=true`.
- **Retry metrics (gRFC A96).** Off by default, as A96 marks them experimental. Turn them on by name:

  ```rust
  let otel = OtelObserver::client(&*provider, "dns:///greeter:50051").enable_metrics([
      "grpc.client.call.retries",             // {retry}, recorded only when above 0
      "grpc.client.call.transparent_retries", // {transparent_retry}, only when above 0
      "grpc.client.call.hedges",              // {hedge}, only when above 0
      "grpc.client.call.retry_delay",         // s, every call: time with no attempt in flight
  ]);
  let channel = channel.observer(otel);
  ```

  Each is a histogram recorded once per call, as it ends, with `grpc.method` and `grpc.target`. Without the OTel crate, your own client `CallObserver` gets the same numbers from `CallSpan::on_retry_stats`.
- **Overload protection.** `OtelObserver` also counts what [overload protection](../server/SKILL.md#overload-protection) did, outside A66 and without attributes: `grpc_compio.server.connection.refused` (`{connection}`), `grpc_compio.server.call.queued`, `grpc_compio.server.call.shed`, `grpc_compio.server.call.over_memory_budget` and `grpc_compio.server.call.queued_cancelled` (a queued call the client cancelled before it started) (`{call}`). A shed call (or one failed past the memory budget) is also an ordinary A66 call with `grpc.status` `RESOURCE_EXHAUSTED`.
- **Per slot.** `OtelObserver` is `!Send`: build one per slot, for the server and for each channel.

### Load-balancing, subchannel and xDS client metrics (gRFC A78, A91, A94)

Policies and the xDS client record outside calls, through one `OtelMetrics` shared by every slot. Each metric is experimental, so off until enabled by name:

```rust
use std::sync::Arc;

use grpc_compio_otel::OtelMetrics;

let metrics = Arc::new(
    OtelMetrics::builder()
        .enable_metrics(["grpc.lb.pick_first.disconnections", "grpc.lb.wrr.rr_fallback"])
        .optional_labels(["grpc.lb.locality"])
        .build(&*provider),
);
let endpoint = Endpoint::from_static("http://greeter:50051").metrics_recorder(metrics.clone());
let xds = XdsClient::builder(bootstrap).metrics_recorder(metrics, "xds:///greeter").build();
let channel = channel.observer(
    OtelObserver::client(&*provider, "xds:///greeter").optional_labels(["grpc.lb.locality"]),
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
- **TCP metrics** (gRFC A80) on Linux come from `TCP_INFO`, sampled about every 5 minutes when the connection reads or writes, and once when it closes: a connection with no I/O at all is sampled only at close. Elsewhere only the connection, read and write metrics are recorded (compio-sim simulates `TCP_INFO`, so simulated runs record them too).
- **Gauges per slot.** The xDS client's gauges are callback gauges (gRFC A79), read when the meter collects; each slot's client reports its own view.
- **Other plugins.** Any `grpc_compio::metrics::MetricsRecorder` works; `grpc_compio::metrics::registry()` lists every metric with its unit and labels. A component can add its own metric with `metrics::register_metric` before plugins are built, and `metrics::register_recorder` gives every channel a recorder (`is_enabled_for_channel` picks which).

### Exporting to Prometheus

grpc-compio-otel only records, into the meter of scope `grpc-compio` of the provider you give it; the app picks the OpenTelemetry SDK and the exporter. For Prometheus, use the official [`opentelemetry-prometheus`](https://docs.rs/opentelemetry-prometheus) exporter as the provider's reader, and serve its registry from a small `/metrics` service of your own on an `HttpServer` (the [http-server](../http-server/SKILL.md#serving-metrics) skill has the whole example, compiled and run):

```rust
use opentelemetry_sdk::metrics::SdkMeterProvider;

let registry = prometheus::Registry::new();
let exporter = opentelemetry_prometheus::exporter().with_registry(registry.clone()).build()?;
let provider = SdkMeterProvider::builder().with_reader(exporter).build();
// Build the observers and `OtelMetrics` from `&provider`. nanometer's histograms:
// the exporter reads no producer, so register the collector (the
// `prometheus` feature, which needs the patched SDK too).
registry.register(Box::new(grpc_compio_otel::HistogramCollector::default()))?;
// The /metrics service answers with the registry's text and the content type
// `text/plain; version=0.0.4`:
//   prometheus::TextEncoder::new().encode_to_string(&registry.gather())
```

- Serve `/metrics` on loopback or a private address, never on `0.0.0.0` by default.
- Names follow OpenTelemetry's Prometheus rules: dots become underscores, the unit is appended (`grpc.server.call.duration` in seconds becomes `grpc_server_call_duration_seconds`), and counters end in `_total`.
- Methods the server doesn't register are labelled `other` (gRFC A66), so a client can't create series at will.
- `HistogramCollector` gives every nanometer histogram in the process, with the names, labels and buckets the exporter gives the SDK's: don't register a second collector for them.

### Per-slot metrics

`OtelSlots`, an observer of the slots, reports what each slot of a set is doing, to show load imbalance and the traffic `route_by` moves between slots:

```rust
let slots = OtelSlots::new(&provider); // one value for every set: it registers the metrics once
let data = Slots::new("data", 4)
    .observer(slots.clone())
    .add_server(move |slot| Server::builder()
        .listen(addr)
        .observer(OtelObserver::new(&provider).slot(&slot)) // opt in: grpc.slots and grpc.slot on the call metrics
        .add_service(GreeterServer::new(MyGreeter::default())))
    .serve();
```

| Metric | Prometheus | What |
|---|---|---|
| `grpc.server.slot.connections` | `grpc_server_slot_connections{grpc_slots, grpc_slot}` | connections each slot serves |
| `grpc.server.slot.calls_in_flight` | `grpc_server_slot_calls_in_flight{grpc_slots, grpc_slot}` | calls running on each slot |
| `grpc.server.slot.routed_in`, `routed_out` | `grpc_server_slot_routed_{in,out}_total{grpc_slots, grpc_slot}` | calls handed to and from each slot |
| `grpc.slot.info` | `grpc_slot_info{grpc_slots, grpc_slot, cpu} 1` | the CPU each slot is pinned to; no `cpu` when unpinned |

- These always carry `grpc.slots`, the set's name, and `grpc.slot`: n series each, and two sets of one process (`data` and `control`) keep theirs apart. The CPU is named once, in `grpc_slot_info`, not on every metric.
- One `OtelSlots` registers the metrics once, when its first set starts, and reports every set it is given: clone it onto all the sets. Don't give one set to two of them.
- They stay registered as long as the provider, whatever happens to the `OtelSlots` value, and keep the counts a set left after it stops (also a set that failed to start: it reads no connection and no call). They use the plain meter, so they work with any SDK.
- `OtelObserver::slot(&slot)` adds `grpc.slots` and `grpc.slot` to the server call metrics too. Each slot records its own series, with no contention between slots; sum them in the query (`sum without (grpc_slot)`) for one series per method.
- `handle.stats()` reads the same counts directly (`stats.name()`, `stats.slots()`), from any thread, also after the slots stop. A `SlotsObserver` of your own gets the same `SlotsStats` when the slots start.

## Channelz and the admin services

Channelz keeps live counters for servers, channels, subchannels and sockets, and serves them as the `grpc.channelz.v1.Channelz` service.

```rust
use grpc_compio::channelz::Channelz;
use grpc_compio_channelz::admin::AdminServices;

let channelz = Channelz::new(); // Send + Sync: one registry shared by every slot

// Per slot: register this server, and serve channelz beside your services.
AdminServices::new(&channelz)
    .add_to(Server::builder().listen(addr))
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve()
    .await?;

// Clients register their channels too.
let channel = Endpoint::from_static("http://[::1]:50051").channelz(&channelz).connect_lazy();
```

- **What is recorded.** Nothing is counted unless the server (`Server::channelz`) or endpoint (`Endpoint::channelz`) is registered. `AdminServices::add_to` registers the server for you.
- **What it shows:**
  - servers per slot, with call counts and listen sockets;
  - channels with their state, call counts and a trace of the latest events (4 KiB per node by default, `Channelz::max_trace_event_memory_per_node`);
  - one subchannel per address;
  - each socket's addresses, TLS session and certificates, streams, messages, keep-alives and GOAWAY.
- **Paging.** Lists come in pages of `max_results`, 100 by default. An unknown id returns `NOT_FOUND`.
- **More admin services.** `AdminServices::add_service(service)` adds services such as CSDS; `names()` lists what is served. Read it with `grpcdebug` or any channelz client.

## Binary logs and call logs

`grpc-compio-logging` logs each call as events: client header, client messages, half-close, server header, server messages, then a trailer (with the status), or a cancel. Both loggers are observers, on a server or on a channel, and each entry is a `tracing` event at `INFO`, inside the call's `grpc.server` or `grpc.client` span. Your subscriber decides where entries go: see the recipes below.

**Binary logs** (gRFC A16) emit `grpc.binarylog.v1.GrpcLogEntry` records under the `grpc_compio::binarylog` target, picked by the `GRPC_BINARY_LOG_FILTER` syntax:

```rust
use grpc_compio_logging::binarylog::{BinaryLog, Filter};

let filter = Filter::from_env()?.unwrap_or_default(); // GRPC_BINARY_LOG_FILTER
let log = BinaryLog::new(filter);                     // per slot
let server = Server::builder().observer(log.clone());
let client = GreeterClient::new(channel.observer(log.clone()));
```

| Filter | Logs |
|---|---|
| `*` | every method, in full |
| `pkg.Svc/*{h:256;m:1024}` | every method of `pkg.Svc`: first 256 header bytes, first 1024 message bytes |
| `pkg.Svc/Get{m}`, `-pkg.Svc/Secret` | full messages without headers; not that method |

- **Precedence.** A method's own pattern beats its service's, which beats `*`.
- **Entries.** Each call has one `call_id`, with `sequence_id_within_call` counting from 1. Server entries carry the client's address and the authority. The event's `grpc_log_entry` field is the encoded entry in base64; its other fields are the call log's (below).
- **Messages** are logged uncompressed.
- **Metadata** leaves out what gRPC and the transport handle (`grpc-*` except `grpc-trace-bin`, `content-type`, `user-agent`, `te`).

**Call logs** (gRPC observability logging) emit structured events under the `grpc_compio::calllog` target, with rules per method and event:

```rust
use grpc_compio_logging::calllog::{CallLog, Config};

let config = Config::from_json(r#"{
  "server_rpc_events": [
    {"methods": ["pkg.Svc/Secret"], "exclude": true},
    {"methods": ["*"], "max_metadata_bytes": 4096, "max_message_bytes": 256,
     "events": ["CLIENT_HEADER", "SERVER_TRAILER"]}
  ],
  "client_rpc_events": [{"methods": ["pkg.Svc/*"]}]
}"#)?;
let log = CallLog::new(config);
```

- **Rules.** The first rule whose `methods` match decides: excluded, or which `events` (all by default) and how many metadata and message bytes to keep (0 by default).
- **Fields.** The message is the event's kind (`client_header`, `server_header`, `client_message`, `server_message`, `client_half_close`, `server_trailer`, `cancel`). Fields, where they apply: `call_id`, `sequence_id`, `logger` (`CLIENT`/`SERVER`), `service_name`, `method_name`, `authority`, `peer`, `timeout_us`, `metadata` (a JSON object, `-bin` values in base64), `status_code` (such as `NOT_FOUND`), `status_message`, `status_details` (base64), `message_length`, `message_data` (base64, within the limit) and `payload_truncated`.
- **Cost.** With no subscriber interested in a logger's target, no call is logged; otherwise a call no rule picks costs one lookup.

### Log recipes

These run in CI (`crates/grpc-compio-logging/tests/recipes.rs`).

**JSON lines** with `tracing-subscriber` (features `fmt`, `json`, `env-filter`): one JSON object per entry, with the call's span.

```rust
tracing_subscriber::fmt()
    .json()
    // The call log's events, and the call spans (grpc_compio::trace) they go to.
    .with_env_filter("grpc_compio::calllog=info,grpc_compio::trace=info")
    .init();
```

**Rolling files** with `tracing-appender`:

```rust
use tracing_subscriber::prelude::*;

let (writer, _guard) = tracing_appender::non_blocking(
    tracing_appender::rolling::daily("/var/log/my-service", "calls.log"),
);
tracing_subscriber::registry()
    .with(
        tracing_subscriber::fmt::layer()
            .json()
            .with_writer(writer)
            .with_filter(tracing_subscriber::filter::Targets::new()
                .with_target("grpc_compio::calllog", tracing::Level::INFO)
                .with_target("grpc_compio::trace", tracing::Level::INFO)),
    )
    .init();
// Keep `_guard` alive: dropping it flushes the file.
```

**OpenTelemetry logs** with `opentelemetry-appender-tracing` (not `tracing-opentelemetry`, which is for spans): each entry becomes a log record with its fields as attributes, linked to the active trace when spans are bridged too.

```rust
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use tracing_subscriber::prelude::*;

let provider = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
    .with_batch_exporter(exporter) // OTLP, ...
    .build();
tracing_subscriber::registry()
    .with(OpenTelemetryTracingBridge::new(&provider).with_filter(
        tracing_subscriber::filter::Targets::new()
            .with_target("grpc_compio::calllog", tracing::Level::INFO),
    ))
    .init();
```

**A binary log file**, as gRPC tools read them: a small layer appends each `grpc_log_entry` as a 4-byte big-endian length and the encoded entry (the format `FileSink` wrote before 0.9).

```rust
use std::io::Write;
use std::sync::Mutex;

use base64::Engine;
use tracing_subscriber::layer::{Context, Layer};

struct BinaryLogFile(Mutex<std::io::BufWriter<std::fs::File>>);

impl<S: tracing::Subscriber> Layer<S> for BinaryLogFile {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() != "grpc_compio::binarylog" {
            return;
        }
        struct Entry(Option<Vec<u8>>);
        impl tracing::field::Visit for Entry {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "grpc_log_entry" {
                    self.0 = base64::engine::general_purpose::STANDARD.decode(value).ok();
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut entry = Entry(None);
        event.record(&mut entry);
        if let Some(bytes) = entry.0 {
            let mut out = self.0.lock().unwrap();
            let _ = out.write_all(&(bytes.len() as u32).to_be_bytes());
            let _ = out.write_all(&bytes);
        }
    }
}
```

Read it back with `prost`: a loop of a 4-byte length and `GrpcLogEntry::decode` (`grpc_compio_logging::binarylog::pb`).

## ORCA load reports

A backend reports its load: per call in a trailer, or out of band on a stream. Clients, and load-balancing policies such as weighted round robin, read the reports.

```rust
use std::time::Duration;

use grpc_compio_orca::{BackendMetrics, CallMetricRecorder, OrcaService, ServerMetricRecorder};

// Server, per slot. One ServerMetricRecorder (Send + Sync) can feed every slot.
Server::builder()
    .listen(addr)
    .add_service(BackendMetrics::new(GreeterServer::new(greeter)).server_metrics(&server_metrics))
    .add_service(OrcaService::new(&server_metrics).min_report_interval(Duration::from_secs(10)).into_server())
    .serve()
    .await?;

// In a handler: record this call's cost.
if let Some(metrics) = CallMetricRecorder::from_request(&request) {
    metrics.record_cpu_utilization(0.42).record_request_cost("db_reads", 3.0);
}
```

```rust
use grpc_compio_orca::client::{LoadReportInterceptor, OobWatcher};

// Per-call reports, from each call's trailers.
let channel = channel.interceptor(LoadReportInterceptor::new(|report| println!("cpu {}", report.cpu_utilization)));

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
