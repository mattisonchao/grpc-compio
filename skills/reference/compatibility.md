# Compatibility

grpc-compio speaks the standard gRPC protocol, so its clients and servers work with every other gRPC implementation. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust:

- unary, client, server and bidirectional streaming, empty streams and large messages,
- custom metadata, status codes and messages, unimplemented methods and services,
- cancellation, deadlines and timeouts,
- compressed requests and responses,
- per-call credentials and connection scaling.

## gRFCs

The gRFCs grpc-compio implements. The [README](../../README.md#features) groups them by feature.

| gRFC | Title | Crate | Notes |
|---|---|---|---|
| [A1](https://github.com/grpc/proposal/blob/master/A1-http-connect-proxy-support.md) | HTTP CONNECT proxies | grpc-compio |  |
| [A3](https://github.com/grpc/proposal/blob/master/A3-channel-tracing.md) | Channel tracing | grpc-compio |  |
| [A6](https://github.com/grpc/proposal/blob/master/A6-client-retries.md) | Retries, hedging and retry throttling | grpc-compio |  |
| [A8](https://github.com/grpc/proposal/blob/master/A8-client-side-keepalive.md) | Client keepalive; server keep-alive enforcement | grpc-compio |  |
| [A9](https://github.com/grpc/proposal/blob/master/A9-server-side-conn-mgt.md) | Server connection management (idle, age, grace) | grpc-compio |  |
| [A14](https://github.com/grpc/proposal/blob/master/A14-channelz.md) | Channelz | grpc-compio-channelz |  |
| [A15](https://github.com/grpc/proposal/blob/master/A15-promote-reflection.md) | Reflection v1 (and v1alpha) | grpc-compio-reflection |  |
| [A16](https://github.com/grpc/proposal/blob/master/A16-binary-logging.md) | Binary logging | grpc-compio-logging |  |
| [A17](https://github.com/grpc/proposal/blob/master/A17-client-side-health-checking.md) | Client-side health checking | grpc-compio-health |  |
| [A21](https://github.com/grpc/proposal/blob/master/A21-service-config-error-handling.md) | Service config error handling | grpc-compio |  |
| [A24](https://github.com/grpc/proposal/blob/master/A24-lb-policy-config.md) | LB policy config in the service config | grpc-compio |  |
| [A27](https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md) | xDS load balancing | grpc-compio-xds |  |
| [A28](https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md) | xDS traffic splitting and routing | grpc-compio-xds |  |
| [A29](https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md) | xDS TLS (certificate providers) | grpc-compio-xds |  |
| [A30](https://github.com/grpc/proposal/blob/master/A30-xds-v3.md) | xDS v3 | grpc-compio-xds |  |
| [A31](https://github.com/grpc/proposal/blob/master/A31-xds-timeout-support-and-config-selector.md) | xDS timeouts and config selector | grpc-compio-xds |  |
| [A32](https://github.com/grpc/proposal/blob/master/A32-xds-circuit-breaking.md) | xDS circuit breaking | grpc-compio-xds |  |
| [A33](https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md) | Fault injection | grpc-compio-fault |  |
| [A36](https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md) | xDS-configured servers | grpc-compio-xds |  |
| [A37](https://github.com/grpc/proposal/blob/master/A37-xds-aggregate-and-logical-dns-clusters.md) | Aggregate and logical DNS clusters | grpc-compio-xds |  |
| [A38](https://github.com/grpc/proposal/blob/master/A38-admin-interface-api.md) | Admin services | grpc-compio-channelz |  |
| [A39](https://github.com/grpc/proposal/blob/master/A39-xds-http-filters.md) | xDS HTTP filters | grpc-compio-xds |  |
| [A40](https://github.com/grpc/proposal/blob/master/A40-csds-support.md) | CSDS | grpc-compio-xds |  |
| [A41](https://github.com/grpc/proposal/blob/master/A41-xds-rbac.md) | xDS RBAC | grpc-compio-xds |  |
| [A42](https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md) | Ring hash | grpc-compio |  |
| [A43](https://github.com/grpc/proposal/blob/master/A43-grpc-authorization-api.md) | Authorization policy | grpc-compio | Static and file-watched policies (`PolicyFileWatcher`); `audit_logging_options` accepted, with optional audit loggers only |
| [A44](https://github.com/grpc/proposal/blob/master/A44-xds-retry.md) | xDS retry | grpc-compio-xds |  |
| [A45](https://github.com/grpc/proposal/blob/master/A45-retry-stats.md) | Retry stats | grpc-compio-otel | Partial: metrics in OpenTelemetry form (A96); `RetryStats` in `CallSpan::on_retry_stats` for other observers; no per-attempt span attributes |
| [A46](https://github.com/grpc/proposal/blob/master/A46-xds-nack-semantics-improvement.md) | xDS NACK semantics | grpc-compio-xds |  |
| [A47](https://github.com/grpc/proposal/blob/master/A47-xds-federation.md) | xDS federation | grpc-compio-xds |  |
| [A48](https://github.com/grpc/proposal/blob/master/A48-xds-least-request-lb-policy.md) | Least request | grpc-compio |  |
| [A50](https://github.com/grpc/proposal/blob/master/A50-xds-outlier-detection.md) | Outlier detection | grpc-compio |  |
| [A51](https://github.com/grpc/proposal/blob/master/A51-custom-backend-metrics.md) | Custom backend metrics (ORCA) | grpc-compio-orca |  |
| [A52](https://github.com/grpc/proposal/blob/master/A52-xds-custom-lb-policies.md) | xDS custom LB policies | grpc-compio-xds |  |
| [A53](https://github.com/grpc/proposal/blob/master/A53-xds-ignore-resource-deletion.md) | Ignore resource deletion | grpc-compio-xds |  |
| [A54](https://github.com/grpc/proposal/blob/master/A54-restrict-control-plane-status-codes.md) | Restricted control-plane status codes | grpc-compio |  |
| [A55](https://github.com/grpc/proposal/blob/master/A55-xds-stateful-session-affinity.md) | Stateful session affinity | grpc-compio-xds |  |
| [A56](https://github.com/grpc/proposal/blob/master/A56-priority-lb-policy.md) | Priority LB policy | grpc-compio |  |
| [A57](https://github.com/grpc/proposal/blob/master/A57-xds-client-failure-mode-behavior.md) | XdsClient failure modes | grpc-compio-xds | Errors with the reason, data kept, does-not-exist timer only once the stream reaches the server; channels and xDS servers keep working while the management server is unreachable |
| [A58](https://github.com/grpc/proposal/blob/master/A58-client-side-weighted-round-robin-lb-policy.md) | Weighted round robin | grpc-compio |  |
| [A60](https://github.com/grpc/proposal/blob/master/A60-xds-stateful-session-affinity-weighted-clusters.md) | Stateful session affinity for weighted clusters | grpc-compio-xds |  |
| [A61](https://github.com/grpc/proposal/blob/master/A61-IPv4-IPv6-dualstack-backends.md) | IPv4/IPv6 dual-stack backends | grpc-compio | Partial: Happy Eyeballs (250 ms) within an endpoint and across pick_first's endpoints, IPv4/IPv6 interleaving, xDS `additional_addresses`; pick_first leaves other endpoints' in-flight connections open, and the attempt delay isn't configurable |
| [A62](https://github.com/grpc/proposal/blob/master/A62-pick-first.md) | pick_first (shuffle, sticky TRANSIENT_FAILURE) | grpc-compio |  |
| [A63](https://github.com/grpc/proposal/blob/master/A63-xds-string-matcher-in-header-matching.md) | xDS string matchers in header matching | grpc-compio-xds |  |
| [A64](https://github.com/grpc/proposal/blob/master/A64-lrs-custom-metrics.md) | LRS custom metrics | grpc-compio-xds |  |
| [A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md) | OpenTelemetry metrics | grpc-compio-otel |  |
| [A68](https://github.com/grpc/proposal/blob/master/A68-random-subsetting.md) | Random subsetting | grpc-compio |  |
| [A71](https://github.com/grpc/proposal/blob/master/A71-xds-fallback.md) | xDS fallback | grpc-compio-xds |  |
| [A74](https://github.com/grpc/proposal/blob/master/A74-xds-config-tears.md) | xDS config tears | grpc-compio-xds |  |
| [A75](https://github.com/grpc/proposal/blob/master/A75-xds-aggregate-cluster-behavior-fixes.md) | Aggregate cluster fixes | grpc-compio-xds |  |
| [A76](https://github.com/grpc/proposal/blob/master/A76-ring-hash-improvements.md) | Ring hash improvements | grpc-compio |  |
| [A78](https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md) | WRR, pick_first and XdsClient metrics | grpc-compio-otel | All of them, off by default (`OtelMetrics`); `grpc.lb.locality` on WRR and, with `OtelObserver::optional_labels`, on attempt metrics; xDS client gauges are per core |
| [A79](https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md) | Non-per-call metrics architecture | grpc-compio | Partial: a fixed instrument registry and a `MetricsRecorder` trait (counters, histograms, gauges) scoped per channel; no callback gauges or plugin registration |
| [A81](https://github.com/grpc/proposal/blob/master/A81-xds-authority-rewriting.md) | xDS authority rewriting | grpc-compio-xds | `auto_host_rewrite` honoured only from a `trusted_xds_server`; each attempt uses its endpoint's hostname; not gated by an env var |
| [A82](https://github.com/grpc/proposal/blob/master/A82-xds-system-root-certs.md) | xDS system root certificates | grpc-compio-xds |  |
| [A90](https://github.com/grpc/proposal/blob/master/A90-health-service-list-method.md) | Health service List method | grpc-compio-health |  |
| [A96](https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md) | OpenTelemetry retry metrics | grpc-compio-otel | `grpc.client.call.retries`, `transparent_retries`, `hedges`, `retry_delay`; off by default (`OtelObserver::enable_metrics`) |
| [A105](https://github.com/grpc/proposal/blob/master/A105-max_concurrent_streams-connection-scaling.md) | MAX_CONCURRENT_STREAMS connection scaling | grpc-compio |  |
| [G2](https://github.com/grpc/proposal/blob/master/G2-http3-protocol.md) | gRPC over HTTP/3 | grpc-compio | `http3` feature; most other implementations don't speak it yet, so connections to them use HTTP/2 |
