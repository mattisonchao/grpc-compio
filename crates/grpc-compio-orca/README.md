# grpc-compio-orca

ORCA (Open Request Cost Aggregation) backend metrics for
[grpc-compio](https://github.com/mattisonchao/grpc-compio), as gRFC
[A51](https://github.com/grpc/proposal/blob/master/A51-custom-backend-metrics.md)
and [A64](https://github.com/grpc/proposal/blob/master/A64-lrs-custom-metrics.md)
describe them.

- **Per-call reports.** Wrap a service in `BackendMetrics`; handlers record
  CPU, memory, application utilization, QPS, EPS, request costs, named
  utilizations and named metrics on the call's `CallMetricRecorder`, and the
  report goes back in the `endpoint-load-metrics-bin` trailer.
- **Server-wide metrics.** A `ServerMetricRecorder`, shared by every slot,
  holds the metrics of the whole server. They fill in what a call didn't
  record, and they are what the out-of-band service streams.
- **Out-of-band reports.** `OrcaService` serves
  `xds.service.orca.v3.OpenRcaService/StreamCoreMetrics`, at the interval
  the client asks for but never faster than a configurable minimum.
- **Client.** `client::load_report` reads a call's report from its
  trailers, `client::LoadReportInterceptor` (added with `channel.interceptor(..)`)
  hands every call's report to a listener, and `client::OobWatcher` keeps an out-of-band stream open for
  any number of listeners.

```rust,ignore
use grpc_compio_orca::{BackendMetrics, CallMetricRecorder, OrcaService, ServerMetricRecorder};

let server_metrics = ServerMetricRecorder::new(); // Send + Sync: share it with every slot

// On each slot:
Server::builder()
    .listen(addr)
    .add_service(BackendMetrics::new(GreeterServer::new(greeter)).server_metrics(&server_metrics))
    .add_service(OrcaService::new(&server_metrics).into_server())
    .serve()
    .await?;

// In a handler: this call's cost, sent back in its trailers.
if let Some(metrics) = CallMetricRecorder::from_request(&request) {
    metrics.record_cpu_utilization(0.42).record_request_cost("db_reads", 3.0);
}
```

The vendored protos are described in [proto/README.md](proto/README.md).

- Guide: [observability skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/observability/SKILL.md)
- API: [docs.rs/grpc-compio-orca](https://docs.rs/grpc-compio-orca)

License: Apache-2.0
