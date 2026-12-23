Gives nanometer's histograms (the call durations and sizes
[`OtelObserver`](crate::OtelObserver) records) to a Prometheus
registry, with the family names, help, labels and buckets that
`opentelemetry-prometheus` gives the SDK's histograms. Register it next
to the exporter, which serves the counters and gauges:

```ignore
let registry = prometheus::Registry::new();
let exporter = opentelemetry_prometheus::exporter().with_registry(registry.clone()).build()?;
let provider = SdkMeterProvider::builder().with_reader(exporter).build();
registry.register(Box::new(HistogramCollector::default()))?;
```

- It covers every nanometer histogram in the process, whichever library
  made it: an app that registers a collector of its own for them must
  not register this one too, or each family is served twice.
- Each series carries the `otel_scope_name` label, as the exporter's
  do (and no `otel_scope_version`: nanometer's scopes have none).
- The exporter's `target_info` family and its options to change names
  (no unit suffixes, a namespace) don't apply here.
- Durations use nanometer's latency buckets, not the exporter's.
- Don't also record an SDK histogram under one of the A66 names
  (`grpc.server.call.duration`, ...): the registry merges the families
  of one name, and the two would mix.

It is built only with the `prometheus` feature, which needs an
OpenTelemetry SDK with `MetricProducer` (see the crate docs): docs.rs, which
builds without it, shows a stand-in of the same name.
