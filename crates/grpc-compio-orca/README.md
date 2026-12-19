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
- **Server-wide metrics.** A `ServerMetricRecorder`, shared by every core,
  holds the metrics of the whole server. They fill in what a call didn't
  record, and they are what the out-of-band service streams.
- **Out-of-band reports.** `OrcaService` serves
  `xds.service.orca.v3.OpenRcaService/StreamCoreMetrics`, at the interval
  the client asks for but never faster than a configurable minimum.
- **Client.** `client::load_report` reads a call's report from its
  trailers, `client::PerCallLoadReports` hands every call's report to a
  listener, and `client::OobWatcher` keeps an out-of-band stream open for
  any number of listeners.

The vendored protos are described in [proto/README.md](proto/README.md).
