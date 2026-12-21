# Compatibility

grpc-compio speaks the standard gRPC protocol, so its clients and servers work with every other gRPC implementation. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust:

- unary, client, server and bidirectional streaming, empty streams and large messages,
- custom metadata, status codes and messages, unimplemented methods and services,
- cancellation, deadlines and timeouts,
- compressed requests and responses,
- per-call credentials and connection scaling.

## Status codes on the client

Where implementations differ, the client follows gRPC C++ and gRPC's own protocol docs ([PROTOCOL-HTTP2.md](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md), [http-grpc-status-mapping.md](https://github.com/grpc/grpc/blob/master/doc/http-grpc-status-mapping.md)), not grpc-go. Sources below are grpc/grpc at `9e14164`.

| Response | grpc-compio and gRPC C++ |
|---|---|
| A non-200 `:status` without `grpc-status` | The code [http-grpc-status-mapping.md](https://github.com/grpc/grpc/blob/master/doc/http-grpc-status-mapping.md) gives (404 `UNIMPLEMENTED`, 503 `UNAVAILABLE`, others `UNKNOWN`...), whatever the content-type: C++'s `CheckServerMetadata` (`src/core/ext/filters/http/client/http_client_filter.cc:59-74`) |
| A non-200 `:status` with `grpc-status`, ending the stream or not | `grpc-status` wins (same source) |
| A 200 with a content-type that isn't `application/grpc*` and no `grpc-status` | `UNKNOWN`. grpc-compio fails it as the headers arrive; C++ doesn't check the content-type (it drops it, `http_client_filter.cc:80`) and ends `UNKNOWN` for the missing `grpc-status` |
| A `grpc-status` that isn't a number, is negative, or is 2147483647 or more | `INTERNAL`. C++'s `GrpcStatusMetadata::ParseMemento` (`src/core/call/metadata_batch.h:477-492`) reports it as a parse error, chttp2 turns that into a stream error (`hpack_parser.cc:1044-1052`, `hpack_parse_result.cc:123-128`) and cancels the call with `INTERNAL` (`parsing.cc:1021-1027`) |
| A `grpc-status` from 17 to 2147483646 | `UNKNOWN`, with the peer's message (C++ keeps the number itself) |
| RST_STREAM `FLOW_CONTROL_ERROR` | `INTERNAL`: [PROTOCOL-HTTP2.md](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md) and C++'s `ErrorCodeToAbslStatusCode` (`src/core/ext/transport/chttp2/transport/http2_status.h:58-77`) |

grpc-go differs on several of these: it reads a non-200 `:status` with a gRPC content-type differently, gives `UNKNOWN` for a `grpc-status` that isn't a number and keeps numbers outside the defined codes as they are, and maps `FLOW_CONTROL_ERROR` to `RESOURCE_EXHAUSTED`.

## Malformed requests on the server

Over HTTP/2, a request the server refuses from its head alone (no gRPC content type, a method other than POST, a bad `grpc-timeout`...; not a deadline that has already passed) gets its trailers-only answer after a random pause of 100 ms to 1 s, log-uniform, as in gRPC C++. C++ marks these rejections for its "tarpit" (`MalformedRequest`, `src/core/ext/filters/http/server/http_server_filter.cc:63-68`), and chttp2 delays their answer by `grpc.http.tarpit_min_duration_ms` to `grpc.http.tarpit_max_duration_ms`, 100 and 1000 by default (`src/core/ext/transport/chttp2/transport/chttp2_transport.cc:451-463`, `MaybeTarpit` at `:2452`, `TarpitDuration` in `transport_common.cc:58-65`). grpc-compio has no setting for the pause. Like C++, which has the tarpit in chttp2 only, HTTP/3 and HTTP/1.1 (grpc-web) refusals go out at once. Until the answer goes out, the stream stays HTTP/2's, so a malformed frame the client sends on it next still gets the stream error RFC 9113 requires.

### h2spec

`h2spec --strict` (v2.6.0) runs in the Interop workflow and must pass, apart from two cases, `generic/2/2` and `generic/2/3` ([`scripts/interop/h2spec.sh`](../../scripts/interop/h2spec.sh) leaves them out). They send a request that isn't gRPC (`GET /`) and wait for a DATA frame. A gRPC server refuses such a request trailers-only, with no DATA frame, so gRPC C++ fails both cases as well. grpc-compio answers like C++.

One known gap, in the h2 crate (0.4.21): HEADERS on a stream the client has reset, while the server still holds that stream, closes the connection with GOAWAY `PROTOCOL_ERROR`. RFC 9113 §5.1 asks for the stream error `STREAM_CLOSED`. §5.4 allows treating a stream error as a connection error, and h2spec's `http2/5.1/9` passes, so only the error code is off ([#156](https://github.com/mattisonchao/grpc-compio/issues/156)).

## Google credentials

grpc-compio-google follows gRPC C++'s Google credentials (`src/core/credentials/call/{oauth2,jwt,external}`, `transport/google_default`), with these differences:

| What | gRPC C++ | grpc-compio-google |
|---|---|---|
| AWS credential source of `external_account` | Builds its request signer once: the region and keys are fetched for the first exchange only, so the exchange fails once temporary role credentials expire | Fetches the region and keys again for every exchange, as Google's auth libraries do |
| Metadata server address | Always `metadata.google.internal.` | `GCE_METADATA_HOST` overrides it, as Google's auth libraries do |
| Token refresh | Refreshes a token with less than 60 s left, before the call | The same, and also refreshes in the background from 5 min before expiry while still serving the cached token |
| Service account JWTs | Caches the token for the last service URL only | Caches tokens for up to 16 service URLs |
| `x-goog-api-client` on external account token exchanges | `gl-cpp/unknown auth/<grpc version> ...` | `gl-rust/unknown auth/<crate version> ...`, with the same fields |

## gRFCs

Every gRFC in [grpc/proposal](https://github.com/grpc/proposal) has a row below: whether gRPC C++, grpc-go, grpc-java and tonic implement it, and grpc-compio's status. The [README](../../README.md#features) groups what grpc-compio supports by feature.

Last checked on 2026-12-20, against grpc/proposal at `c4878b1` and gRPC C++ 1.86.1, grpc-go 1.86.0, grpc-java 1.86.0 and tonic 0.14.11. A weekly job (`.github/workflows/grfc-watch.yml`) compares the proposals and these releases with that baseline (`scripts/grfc-watch/baseline.txt`). When something changed, it opens or updates one issue labelled `grfc-watch`. To run the same check locally, use `just grfc-watch`.

How to read the tables:

- **Status** is the gRFC's own status. A gRFC's header often lags behind the code, so for A and G gRFCs it's our reading of the header and the implementations together. For example, a "Draft" that ships in all three languages is listed as Implemented.
- **C++, Go, Java**: "yes (1.57)" means implemented, with the first release where we found it. A version is given only where a release note or grpc's [xDS features list](https://github.com/grpc/grpc/blob/master/doc/grpc_xds_features.md) says so. A **?** marks a cell that no source confirmed: it comes from the gRFC header or general knowledge. Corrections are welcome.
- **tonic**: checked in the tonic 0.14.11 source (tonic, tonic-health, tonic-reflection). tonic has no xDS, service config, retries or load-balancing policies, so those rows say no.
- **grpc-compio**: Yes, Partial (what's missing), Planned (the issue), No, or N/A. The crate that implements it is named in parentheses.

### General and xDS gRFCs (A, G)

| gRFC | Title | Status | C++ | Go | Java | tonic | grpc-compio |
|---|---|---|---|---|---|---|---|
| [A1](https://github.com/grpc/proposal/blob/master/A1-http-connect-proxy-support.md) | HTTP CONNECT Proxy Support | Implemented | yes | yes? | yes? | no | Yes (grpc-compio) |
| [A2](https://github.com/grpc/proposal/blob/master/A2-service-configs-in-dns.md) | Service Config via DNS | Implemented | yes | yes? | yes? | no | Planned for 0.9.0 ([#86](https://github.com/mattisonchao/grpc-compio/issues/86)); the service config format itself is in (A6, A21, A24) |
| [A3](https://github.com/grpc/proposal/blob/master/A3-channel-tracing.md) | Channel Tracing | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio) |
| [A5](https://github.com/grpc/proposal/blob/master/A5-grpclb-in-dns.md) | Load Balancing and DNS | Implemented | yes | yes? | yes? | no | Yes (grpc-compio, feature `dns-records`): `DnsResolver::srv_queries`, `Endpoint::dns_srv_queries`; off by default, as gRPC C++ |
| [A6](https://github.com/grpc/proposal/blob/master/A6-client-retries.md) | gRPC Retry Design | Implemented | partial (no hedging) | partial (no hedging) | yes | no | Yes (grpc-compio) |
| [A8](https://github.com/grpc/proposal/blob/master/A8-client-side-keepalive.md) | Client-side Keepalive | Implemented | yes | yes | yes | yes | Yes (grpc-compio) |
| [A9](https://github.com/grpc/proposal/blob/master/A9-server-side-conn-mgt.md) | Server-side Connection Management | Implemented | yes | yes | yes | partial (no max_connection_idle, no ping enforcement) | Yes (grpc-compio) |
| [A10](https://github.com/grpc/proposal/blob/master/A10-avoid-grpclb-and-service-config-for-localhost-and-ip-literals.md) | Special case localhost and ip literals for service-config and grpclb-in-DNS | Draft | no? | no? | no? | n/a (no grpclb/service config) | N/A until [#86](https://github.com/mattisonchao/grpc-compio/issues/86) and [#87](https://github.com/mattisonchao/grpc-compio/issues/87) land; then planned with them |
| [A14](https://github.com/grpc/proposal/blob/master/A14-channelz.md) | gRPC Channelz | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio-channelz) |
| [A15](https://github.com/grpc/proposal/blob/master/A15-promote-reflection.md) | Promote Reflection | Implemented | yes? | yes? | yes? | yes | Yes (grpc-compio-reflection) |
| [A16](https://github.com/grpc/proposal/blob/master/A16-binary-logging.md) | gRPC Binary Logging | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio-logging) |
| [A17](https://github.com/grpc/proposal/blob/master/A17-client-side-health-checking.md) | Client-Side Health Checking | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio-health) |
| [A18](https://github.com/grpc/proposal/blob/master/A18-tcp-user-timeout.md) | TCP User Timeout | Implemented | yes? | yes? | yes? | no | Planned for 0.9.0 ([#34](https://github.com/mattisonchao/grpc-compio/issues/34)) |
| [A21](https://github.com/grpc/proposal/blob/master/A21-service-config-error-handling.md) | Service Config Error Handling | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio) |
| [A24](https://github.com/grpc/proposal/blob/master/A24-lb-policy-config.md) | Load Balancing Policy Configuration | Implemented | yes | yes? | yes? | no | Yes (grpc-compio) |
| [A26](https://github.com/grpc/proposal/blob/master/A26-grpclb-selection.md) | gRPCLB Selection | Implemented | yes | yes? | yes? | no | Yes (grpc-compio-grpclb): balancers from the `GrpclbBalancers` resolver attribute; `round_robin` or `pick_first` children |
| [A27](https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md) | xDS-Based Global Load Balancing | Implemented | yes (1.30) | yes (1.30) | yes (1.30) | no | Yes (grpc-compio-xds) |
| [A28](https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md) | gRPC xDS traffic splitting and routing | Implemented | yes (1.31) | yes (1.31) | yes (1.31) | no | Yes (grpc-compio-xds) |
| [A29](https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md) | xDS-Based Security for gRPC Clients and Servers | Implemented | yes (1.41) | yes (1.41) | yes (1.41) | no | Yes (grpc-compio-xds) |
| [A30](https://github.com/grpc/proposal/blob/master/A30-xds-v3.md) | xDS v3 Support | Implemented | yes (1.36) | yes (1.36) | yes (1.36) | no | Yes (grpc-compio-xds) |
| [A31](https://github.com/grpc/proposal/blob/master/A31-xds-timeout-support-and-config-selector.md) | gRPC xDS Timeout Support and Config Selector Design | Implemented | yes (1.37.1) | yes (1.37.0) | yes (1.37.1) | no | Yes (grpc-compio-xds) |
| [A32](https://github.com/grpc/proposal/blob/master/A32-xds-circuit-breaking.md) | gRPC xDS circuit breaking | Implemented | yes (1.37.1) | yes (1.37.0) | yes (1.37.1) | no | Yes (grpc-compio-xds) |
| [A33](https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md) | Client-Side Fault Injection | Implemented | yes (1.37.1) | yes (1.37.0) | yes (1.37.1) | no | Yes (grpc-compio-fault) |
| [A36](https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md) | xDS-Enabled Servers | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio-xds) |
| [A37](https://github.com/grpc/proposal/blob/master/A37-xds-aggregate-and-logical-dns-clusters.md) | xDS Aggregate and Logical DNS Clusters | Implemented | yes (1.47) | yes (1.52.2) | yes (1.39) | no | Yes (grpc-compio-xds) |
| [A38](https://github.com/grpc/proposal/blob/master/A38-admin-interface-api.md) | Admin Interface API | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio-channelz) |
| [A39](https://github.com/grpc/proposal/blob/master/A39-xds-http-filters.md) | xDS HTTP Filter Support | Implemented | yes (1.37.1) | yes (1.37.0) | yes (1.37.1) | no | Yes (grpc-compio-xds) |
| [A40](https://github.com/grpc/proposal/blob/master/A40-csds-support.md) | xDS Configuration Dump via Client Status Discovery Service in gRPC | Implemented | yes (1.37.1) | yes (1.37.0) | yes (1.37.1) | no | Yes (grpc-compio-xds) |
| [A41](https://github.com/grpc/proposal/blob/master/A41-xds-rbac.md) | xDS RBAC Support | Implemented | yes (1.51) | yes (1.42) | yes (1.42) | no | Yes (grpc-compio-xds) |
| [A42](https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md) | xDS Ring Hash LB Policy | Implemented | yes (1.40) | yes (1.41) | yes (1.40.1) | no | Yes (grpc-compio) |
| [A43](https://github.com/grpc/proposal/blob/master/A43-grpc-authorization-api.md) | gRPC authorization API | Implemented | yes | yes | yes? | no | Yes (grpc-compio): static and file-watched policies (`PolicyFileWatcher`); audit logging (A59) |
| [A44](https://github.com/grpc/proposal/blob/master/A44-xds-retry.md) | gRPC xDS Retry Support | Implemented | yes (1.40) | yes (1.41) | yes (1.40.1) | no | Yes (grpc-compio-xds) |
| [A45](https://github.com/grpc/proposal/blob/master/A45-retry-stats.md) | Exposing OpenCensus Metrics and Tracing for gRPC retry | Implemented | yes (1.41)? | no? | yes (1.41)? | no | Partial (grpc-compio-otel): metrics in OpenTelemetry form (A96); `RetryStats` in `CallSpan::on_retry_stats` for other observers; no per-attempt span attributes ([#42](https://github.com/mattisonchao/grpc-compio/issues/42)) |
| [A46](https://github.com/grpc/proposal/blob/master/A46-xds-nack-semantics-improvement.md) | xDS NACK Semantics Improvement | Implemented | yes (1.41)? | yes? | yes? | no | Yes (grpc-compio-xds) |
| [A47](https://github.com/grpc/proposal/blob/master/A47-xds-federation.md) | xDS Federation | Implemented | yes (1.55) | yes (1.55) | yes (1.55) | no | Yes (grpc-compio-xds) |
| [A48](https://github.com/grpc/proposal/blob/master/A48-xds-least-request-lb-policy.md) | xDS Least Request LB Policy | Implemented | no | yes (1.73) | yes (1.48) | no | Yes (grpc-compio) |
| [A50](https://github.com/grpc/proposal/blob/master/A50-xds-outlier-detection.md) | gRPC xDS Outlier Detection Support | Implemented | yes (1.51) | yes (1.50) | yes (1.49) | no | Yes (grpc-compio) |
| [A51](https://github.com/grpc/proposal/blob/master/A51-custom-backend-metrics.md) | Custom Backend Metrics Support | Implemented | yes (1.54)? | yes (1.54)? | yes (1.48)? | no | Yes (grpc-compio-orca) |
| [A52](https://github.com/grpc/proposal/blob/master/A52-xds-custom-lb-policies.md) | gRPC xDS Custom Load Balancer Configuration | Implemented | yes (1.55) | yes (1.56) | yes (1.47) | no | Yes (grpc-compio-xds) |
| [A53](https://github.com/grpc/proposal/blob/master/A53-xds-ignore-resource-deletion.md) | Option for Ignoring xDS Resource Deletion | Implemented | yes (1.48) | yes (1.55) | yes (1.48) | no | Yes (grpc-compio-xds) |
| [A54](https://github.com/grpc/proposal/blob/master/A54-restrict-control-plane-status-codes.md) | Restrict Control-Plane Status Codes | Implemented | yes? | yes? | yes? | no? | Yes (grpc-compio) |
| [A55](https://github.com/grpc/proposal/blob/master/A55-xds-stateful-session-affinity.md) | xDS-Based Stateful Session Affinity for Proxyless gRPC | Implemented | yes (1.61) | no? | no? | no | Yes (grpc-compio-xds) |
| [A56](https://github.com/grpc/proposal/blob/master/A56-priority-lb-policy.md) | `priority_experimental` LB policy | Implemented | yes (1.30) | yes (1.30) | yes (1.30) | no | Yes (grpc-compio) |
| [A57](https://github.com/grpc/proposal/blob/master/A57-xds-client-failure-mode-behavior.md) | XdsClient Failure Mode Behavior | Implemented | yes? | yes? | yes? | no | Yes (grpc-compio-xds): Errors with the reason, data kept, does-not-exist timer only once the stream reaches the server; channels and xDS servers keep working while the management server is unreachable |
| [A58](https://github.com/grpc/proposal/blob/master/A58-client-side-weighted-round-robin-lb-policy.md) | `weighted_round_robin` LB policy | Implemented | yes (1.55) | yes (1.56) | yes (1.54) | no | Yes (grpc-compio) |
| [A59](https://github.com/grpc/proposal/blob/master/A59-audit-logging.md) | gRPC Audit Logging | Implemented | yes (1.57)? | yes (1.57)? | no? | no | Yes (grpc-compio): authorization policies (JSON and in code), `stdout_logger`, custom loggers through a process-wide factory registry; the principal is the client's SPIFFE ID. The xDS RBAC filter's `StdoutAuditLog` and `TypedStruct` loggers need `GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING`, as in C++ |
| [A60](https://github.com/grpc/proposal/blob/master/A60-xds-stateful-session-affinity-weighted-clusters.md) | xDS-Based Stateful Session Affinity for Weighted Clusters | Implemented | yes (1.61) | no? | no? | no | Yes (grpc-compio-xds) |
| [A61](https://github.com/grpc/proposal/blob/master/A61-IPv4-IPv6-dualstack-backends.md) | IPv4 and IPv6 Dualstack Backend Support | Implemented | yes (1.66.1) | yes (1.71) | no? | no | Partial (grpc-compio): Happy Eyeballs (250 ms) within an endpoint and across pick_first's endpoints, IPv4/IPv6 interleaving, xDS `additional_addresses`; pick_first leaves other endpoints' in-flight connections open, and the attempt delay isn't configurable ([#65](https://github.com/mattisonchao/grpc-compio/issues/65) adds the knob) |
| [A62](https://github.com/grpc/proposal/blob/master/A62-pick-first.md) | `pick_first`: sticky TRANSIENT_FAILURE and address order randomization | Implemented | yes (1.58) | yes (1.56) | yes (1.58.1) | no | Yes (grpc-compio) |
| [A63](https://github.com/grpc/proposal/blob/master/A63-xds-string-matcher-in-header-matching.md) | xDS StringMatcher in Header Matching | Implemented | yes (1.56) | yes (1.56) | yes (1.53) | no | Yes (grpc-compio-xds) |
| [A64](https://github.com/grpc/proposal/blob/master/A64-lrs-custom-metrics.md) | xDS LRS Custom Metrics Support | Implemented | yes (1.54) | yes (1.63) | yes (1.57) | no | Yes (grpc-compio-xds): the calls' ORCA named metrics in LRS `load_metric_stats`, per locality; with A85 (the default) only those `lrs_report_endpoint_metrics` names, as `named_metrics.<key>` |
| [A65](https://github.com/grpc/proposal/blob/master/A65-xds-mtls-creds-in-bootstrap.md) | mTLS Credentials in xDS Bootstrap File | Implemented | yes (1.65) | yes (1.61) | no? | no | Planned for 0.9.0 ([#44](https://github.com/mattisonchao/grpc-compio/issues/44)); the bootstrap accepts only `insecure` |
| [A66](https://github.com/grpc/proposal/blob/master/A66-otel-stats.md) | OpenTelemetry Metrics | Implemented | yes (1.62)? | yes (1.65)? | yes (1.61)? | no | Yes (grpc-compio-otel): optional labels from the pick (`Picked::with_label`, `OtelObserver::optional_labels`) |
| [A68](https://github.com/grpc/proposal/blob/master/A68-random-subsetting.md) | Random subsetting with rendezvous hashing LB policy | Draft | no? | no? | no? | no | Yes (grpc-compio) |
| [A69](https://github.com/grpc/proposal/blob/master/A69-crl-enhancements.md) | Certificate Revocation List Enhancements | Implemented | yes (1.60)? | yes (1.62)? | yes? | no | Planned for 0.9.0 ([#45](https://github.com/mattisonchao/grpc-compio/issues/45)); possible today through `from_rustls` |
| [A71](https://github.com/grpc/proposal/blob/master/A71-xds-fallback.md) | xDS Fallback | Implemented | yes (1.67) | yes (1.70) | yes (1.71) | no | Yes (grpc-compio-xds) |
| [A72](https://github.com/grpc/proposal/blob/master/A72-open-telemetry-tracing.md) | OpenTelemetry Tracing | Implemented | yes? | yes | yes (1.72) | no | Planned for 0.9.0 ([#42](https://github.com/mattisonchao/grpc-compio/issues/42), [#118](https://github.com/mattisonchao/grpc-compio/issues/118)); built-in `tracing` spans only |
| [A74](https://github.com/grpc/proposal/blob/master/A74-xds-config-tears.md) | xDS Config Tears | Implemented | yes (1.66)? | yes | yes (1.72) | no | Yes (grpc-compio-xds) |
| [A75](https://github.com/grpc/proposal/blob/master/A75-xds-aggregate-cluster-behavior-fixes.md) | xDS Aggregate Cluster Behavior Fixes | Implemented | yes (1.61) | no? | no? | no | Yes (grpc-compio-xds) |
| [A76](https://github.com/grpc/proposal/blob/master/A76-ring-hash-improvements.md) | Improvements to the Ring Hash LB Policy | Implemented | yes (1.86) | yes (1.80) | no? | no | Yes (grpc-compio) |
| [A78](https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md) | gRPC OTel Metrics for WRR, Pick First, and XdsClient | Implemented | yes (1.63) | yes (1.81) | yes (1.64) | no | Yes (grpc-compio-otel): All of them, off by default (`OtelMetrics`); `grpc.lb.locality` on WRR and, with `OtelObserver::optional_labels`, on attempt metrics; the xDS client gauges are callback gauges (A79), one per core |
| [A79](https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md) | Non-per-call Metrics Architecture | Implemented | yes (1.62)? | yes (1.65)? | yes (1.62)? | no | Yes (grpc-compio, grpc-compio-otel): `MetricsRecorder` with counters, histograms, gauges, up/down counters and callback gauges (`MetricsScope::register_callback`); `register_metric` (the instruments registry) and `register_recorder` (the stats plugin registry, filtered per channel and server); `OtelMetrics` records every kind. No callback `min_interval`: the plugin's collection interval decides |
| [A80](https://github.com/grpc/proposal/blob/master/A80-tcp-telemetry.md) | Export TCP Telemetry from gRPC | In review | partial (1.74, TCP metrics to OTel) | no? | partial (1.81, subset) | no | Partial (grpc-compio): `grpc.tcp.connections_created`, `connection_count`, `syscall_reads`/`read_size` (each socket read) and `syscall_writes`/`write_size` (each flush to the socket: one write, or a few when the kernel takes less) for every TCP connection a channel dials or a server accepts; on Linux, `min_rtt`, `delivery_rate`, `packets_sent`, `packets_retransmitted`, `packets_spurious_retransmitted`, `recurring_retransmits`, `bytes_sent` and `bytes_retransmitted` from `TCP_INFO`, sampled about every 5 minutes as the connection reads or writes, and when it closes: a connection with no I/O at all is sampled only when it closes. All off by default, with the optional `network.local/peer.address/port`. Not yet: `sender_latency` and `transfer_latency` (`SO_TIMESTAMPING`), and no interval setting |
| [A81](https://github.com/grpc/proposal/blob/master/A81-xds-authority-rewriting.md) | xDS Authority Rewriting | Implemented | yes (1.73) | yes (1.79) | yes (1.78) | n/a (no xDS) | Yes (grpc-compio-xds): `auto_host_rewrite` honoured only from a `trusted_xds_server`; each attempt uses its endpoint's hostname; not gated by an env var |
| [A82](https://github.com/grpc/proposal/blob/master/A82-xds-system-root-certs.md) | xDS System Root Certificates | Implemented | yes (1.73) | yes (1.71) | yes (1.78) | n/a (no xDS) | Yes (grpc-compio-xds) |
| [A83](https://github.com/grpc/proposal/blob/master/A83-xds-gcp-authn-filter.md) | xDS GCP Authentication Filter | Implemented | yes (1.73) | yes (1.86) | yes (1.78) | n/a (no xDS) | Yes (grpc-compio-xds, `gcp-authn` feature): identity tokens from grpc-compio-google for the audience in the cluster's metadata under the filter's name; a per-instance LRU of credentials kept across updates; replaces app-set per-call credentials, as C++; not gated by an env var (C++ has none). Without the feature the filter type is unsupported |
| [A85](https://github.com/grpc/proposal/blob/master/A85-lrs-custom-metrics-changes.md) | Changes to xDS LRS Custom Metrics Support | Implemented | yes (1.82) | yes (1.81) | yes (1.83) | n/a (no xDS) | Yes (grpc-compio-xds): `lrs_report_endpoint_metrics` picks `cpu_utilization`, `mem_utilization`, `application_utilization` and `named_metrics.*` or `named_metrics.<key>`; `GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false` restores A64's behavior, as in C++ |
| [A86](https://github.com/grpc/proposal/blob/master/A86-xds-http-connect.md) | xDS-Based HTTP CONNECT | Implemented | yes? | yes (1.83) | yes (1.72) | n/a (no xDS) | Yes (grpc-compio-xds): `Http11ProxyUpstreamTransport` (plaintext or TLS inside); the proxy address from the endpoint's metadata, else its locality's; behind `GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT`, as in C++ |
| [A87](https://github.com/grpc/proposal/blob/master/A87-mtls-spiffe-support.md) | mTLS SPIFFE Support | Implemented | yes (1.75) | yes? | yes (1.77) | no | Planned for 0.9.0 ([#45](https://github.com/mattisonchao/grpc-compio/issues/45)) |
| [A88](https://github.com/grpc/proposal/blob/master/A88-xds-data-error-handling.md) | xDS Data Error Handling | Implemented | yes (behind `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING`, off) | yes? | yes (1.78) | n/a (no xDS) | Yes (grpc-compio-xds): as C++, behind `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING` (off by default). The watcher API (`WatchUpdate::Error` / `AmbientError`, `XdsError::code()`) and CSDS states always follow A88; without the variable, deletions follow A53 and resource errors (TP3) and the A88 server features are ignored |
| [A89](https://github.com/grpc/proposal/blob/master/A89-backend-service-metric-label.md) | Backend Service Metric Label | Implemented | yes (1.76) | yes (1.78) | yes (1.73) | n/a (no xDS) | Yes (grpc-compio, grpc-compio-otel): `grpc.lb.backend_service` (the xDS cluster) on attempt metrics, WRR metrics, and the subchannel and outlier detection metrics |
| [A90](https://github.com/grpc/proposal/blob/master/A90-health-service-list-method.md) | Add List Method to gRPC Health Service | Final | yes? | yes (1.73?) | yes? | no | Yes (grpc-compio-health) |
| [A91](https://github.com/grpc/proposal/blob/master/A91-outlier-detection-metrics.md) | gRPC Metrics for Outlier Detection | Implemented | yes (1.86) | partial (1.77, no backend_service label) | no | no | Yes (grpc-compio): `grpc.lb.outlier_detection.ejections_enforced` and `ejections_unenforced`, off by default, with `grpc.lb.backend_service` |
| [A93](https://github.com/grpc/proposal/blob/master/A93-xds-ext-proc.md) | xDS ExtProc Support | In review | no? | no? | partial (1.85, in progress) | n/a (no xDS) | No |
| [A94](https://github.com/grpc/proposal/blob/master/A94-subchannel-otel-metrics.md) | OTel metrics for Subchannels | Implemented | yes (1.84) | yes (1.84) | yes (1.76) | no | Yes (grpc-compio): `grpc.subchannel.disconnections` (with `grpc.disconnect_error`), `connection_attempts_succeeded`, `connection_attempts_failed` and `open_connections` (with `grpc.security_level`), off by default, with `grpc.lb.backend_service` and `grpc.lb.locality` from the endpoint (`EndpointLabels`, `Locality`); pick_first's A78 metrics are still recorded |
| [A95](https://github.com/grpc/proposal/blob/master/A95-xds-endpoint-fallback.md) | xDS Endpoint Fallback | Approved | no? | no? | partial (1.86, LEDS) | n/a (no xDS) | No |
| [A96](https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md) | OTel Metrics for Retries | Implemented | yes (1.75) | no? | yes (1.77) | no | Yes (grpc-compio-otel): `grpc.client.call.retries`, `transparent_retries`, `hedges`, `retry_delay`; off by default (`OtelObserver::enable_metrics`) |
| [A97](https://github.com/grpc/proposal/blob/master/A97-xds-jwt-call-creds.md) | xDS JWT Call Credentials | Implemented | yes? | yes (1.77) | yes? | n/a (no xDS) | Planned for 0.9.0 ([#80](https://github.com/mattisonchao/grpc-compio/issues/80)) |
| [A101](https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md) | xDS-Based setting SNI and server certificate SAN validation | Implemented | yes (1.80) | yes (1.81) | yes (1.78) | n/a (no xDS) | Yes (grpc-compio-xds), with `xds_credentials(true)`: SNI from `auto_host_sni` or `sni`, else none; `auto_sni_san_validation` checks a DNS SAN against it. As C++: `GRPC_EXPERIMENTAL_XDS_SNI` (on by default; false ignores the fields) and the revert switch `GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE` (sends the channel's host when no SNI applies). Follows the gRFC where C++ master rejects all certs when no SNI is sent with `auto_sni_san_validation` (we use the SAN matchers then) |
| [A102](https://github.com/grpc/proposal/blob/master/A102-xds-grpc-service.md) | xDS `GrpcService` Support and Header Representations | Draft | yes? | no? | no? | n/a (no xDS) | Partial (grpc-compio-xds): `GrpcService` and `HeaderValue` validation, crate-private (trusted servers give credentials and initial metadata, others must name a target the bootstrap's `allowed_grpc_services` allows). No consumer yet (ext_authz, ext_proc), so no side channel is opened, and, as in C++ without such a consumer, `allowed_grpc_services` isn't read; header mutation rules come with the first filter that needs them |
| [A103](https://github.com/grpc/proposal/blob/master/A103-xds-composite-filter.md) | xDS Composite Filter | In review | no? | no? | no? | n/a (no xDS) | A103: supported except CEL matcher inputs; A106 partial (request-header inputs, string matchers, matcher lists and exact/prefix trees; CEL inputs and matchers are NACKed). Clients and servers, with per-route overrides; behind `GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER`, as in C++ (grpc-compio-xds) |
| [A105](https://github.com/grpc/proposal/blob/master/A105-max_concurrent_streams-connection-scaling.md) | MAX_CONCURRENT_STREAMS Connection Scaling | Implemented | yes (1.84) | no? | no? | no | Yes (grpc-compio) |
| [A107](https://github.com/grpc/proposal/blob/master/A107-tls-private-key-offloading.md) | TLS Private Key Offloading | Implemented | yes (1.80) | n/a (crypto.Signer already)? | no? | no | Planned for 0.9.0 ([#98](https://github.com/mattisonchao/grpc-compio/issues/98)) |
| [A108](https://github.com/grpc/proposal/blob/master/A108-otel-custom-per-call-label.md) | OpenTelemetry Custom Per-Call Metric Label | Implemented | no? | yes (1.81) | yes (1.81) | no | Yes (grpc-compio, grpc-compio-otel): `client::TelemetryLabel` request extension; `grpc.client.call.custom` on the A66 client and A96 retry metrics with `OtelObserver::optional_labels`. RLS has no metrics of its own yet, so nothing else carries it |
| [A110](https://github.com/grpc/proposal/blob/master/A110-child-channel-plugins.md) | Child Channel Options | Implemented | yes (1.85) | no? | yes (1.83) | no | Planned for 0.9.0 ([#100](https://github.com/mattisonchao/grpc-compio/issues/100)) |
| [A113](https://github.com/grpc/proposal/blob/master/A113-pick-first-weighted-shuffling.md) | pick_first: Weighted Random Shuffling | Implemented | yes (behind `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING`, off) | yes (1.79) | yes (1.80) | no | Yes (grpc-compio, grpc-compio-xds): as C++, behind `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING` (off by default): pick_first's `shuffleAddressList` shuffles by endpoint weight, and xDS endpoint weights are normalized (UQ1.31) |
| [A114](https://github.com/grpc/proposal/blob/master/A114-wrr-metric-names-for-computing-utilization.md) | WRR Support for Custom Backend Metrics | Implemented | yes (1.84; 1.82 guarded) | no? | yes (1.81) | no | Yes (grpc-compio, grpc-compio-xds): `metricNamesForComputingUtilization`, behind `GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS` (read as gRPC C++ reads experiments) |
| [A115](https://github.com/grpc/proposal/blob/master/A115-remove-priority-lb-child-policy-cache.md) | disable Priority LB policy child policy retention cache | Implemented | n/a (keeps the cache on purpose) | yes (1.81) | yes (1.82) | n/a (no xDS) | Matches C++: removed children stay cached for the retention time (A115 changes only Go and Java) |
| [A118](https://github.com/grpc/proposal/blob/master/A118-tls-telemetry.md) | TLS Telemetry | Approved | no? | no? | no? | no | Partial (grpc-compio): `grpc.client.tls.handshakes` and `grpc.server.tls.handshakes` (result, resumption; locality and backend service on the client), off by default, for TLS over TCP, Unix sockets, connectors and proxies. Not yet: HTTP/3's QUIC handshakes, and the private key and certificate selection offload histograms |
| [A120](https://github.com/grpc/proposal/blob/master/A120-postquantum-cryptography.md) | Post-Quantum Cryptography | Implemented | yes (1.83) | yes (Go 1.24+ stdlib default)? | partial (1.84, S2A only)? | partial (tls-aws-lc: rustls X25519MLKEM768 default) | Planned for 0.9.0 ([#32](https://github.com/mattisonchao/grpc-compio/issues/32), `tls-aws-lc`); ring has no post-quantum key exchange |
| [G1](https://github.com/grpc/proposal/blob/master/G1-true-binary-metadata.md) | True Binary Metadata | Draft | no | no | no | no | Planned for 0.9.0 ([#96](https://github.com/mattisonchao/grpc-compio/issues/96)) |
| [G2](https://github.com/grpc/proposal/blob/master/G2-http3-protocol.md) | gRPC over HTTP/3 | Implemented | no | no | no | no | Yes (grpc-compio): `http3` feature; most other implementations don't speak it yet, so connections to them use HTTP/2 |

### Language-specific gRFCs (L)

These change one implementation's API or build, so the C++/Go/Java/tonic columns don't apply. The last column says whether grpc-compio has the same capability, by whatever name.

| gRFC | Title | Language | Status | grpc-compio |
|---|---|---|---|---|
| [L1](https://github.com/grpc/proposal/blob/master/L1-cpp-stream-coalescing.md) | C++ streaming coalescing API's | C++ | Draft | N/A |
| [L2](https://github.com/grpc/proposal/blob/master/L2-cpp-completion-queue-creation-api.md) | API changes: Completion Queue creation | C++ | Approved | N/A |
| [L5](https://github.com/grpc/proposal/blob/master/L5-node-client-interceptors.md) | NodeJS Client Interceptors | Node.js | Final | Equivalent: interceptors and `Layer` |
| [L6](https://github.com/grpc/proposal/blob/master/L6-core-allow-cpp.md) | Allow C++ in gRPC Core Library | C++ | Approved | N/A |
| [L7](https://github.com/grpc/proposal/blob/master/L7-go-metadata-api.md) | Go Metadata API Change | Go | Ready for implementation | N/A |
| [L8](https://github.com/grpc/proposal/blob/master/L8-cpp-internalization.md) | Separate internal-only and public sections of the C++ wrapping | C++ | Approved | N/A |
| [L9](https://github.com/grpc/proposal/blob/master/L9-go-resolver-balancer-API.md) | Resolver and balancer API changes | Go | Implemented | Equivalent: resolver and LB policy traits |
| [L11](https://github.com/grpc/proposal/blob/master/L11-ruby-interceptors.md) | Ruby interceptors | Ruby | Implemented | Equivalent: interceptors and `Layer` |
| [L12](https://github.com/grpc/proposal/blob/master/L12-csharp-interceptors.md) | C# interceptors | C#/.NET | Approved | Equivalent: interceptors and `Layer` |
| [L13](https://github.com/grpc/proposal/blob/master/L13-python-interceptors.md) | gRPC Python Interceptors | Python | Approved | Equivalent: interceptors and `Layer` |
| [L15](https://github.com/grpc/proposal/blob/master/L15-php-interceptors.md) | PHP interceptors | PHP | Approved | Equivalent: interceptors and `Layer` |
| [L17](https://github.com/grpc/proposal/blob/master/L17-cpp-sync-server-exceptions.md) | C++ synchronous server should catch exceptions from method handlers | C++ | Approved | N/A |
| [L18](https://github.com/grpc/proposal/blob/master/L18-core-remove-grpc-alarm.md) | Delete grpc_alarm from gRPC core API | C-core | Approved | N/A |
| [L21](https://github.com/grpc/proposal/blob/master/L21-core-gpr-review.md) | Privatize gpr_ headers that are not used by wrapped languages | C-core | Approved | N/A |
| [L22](https://github.com/grpc/proposal/blob/master/L22-cpp-change-grpcpp-dir-name.md) | gRPC C++ Public Header Directory Change | C++ | Approved | N/A |
| [L23](https://github.com/grpc/proposal/blob/master/L23-node-protobufjs-library.md) | Standalone Node.js gRPC+Protobuf.js Library API | Node.js | Ready for implementation | N/A |
| [L24](https://github.com/grpc/proposal/blob/master/L24-cpp-extensible-api.md) | C++ Extensible api | C++ | Draft | N/A |
| [L25](https://github.com/grpc/proposal/blob/master/L25-cpp-expose-buffer-reader-writer.md) | [C++] Make GrpcProtoBuffer{Reader\|Writer} Public | C++ | Draft | N/A |
| [L26](https://github.com/grpc/proposal/blob/master/L26-cpp-raw-codegen-api.md) | [C++] Add Raw API to C++ Server-Side Generated Code | C++ | Draft | N/A |
| [L29](https://github.com/grpc/proposal/blob/master/L29-cpp-opencensus-filter.md) | C++ API Changes for OpenCensus Integration | C++ | In review | N/A |
| [L30](https://github.com/grpc/proposal/blob/master/L30-cpp-control-max-threads-in-SyncServer.md) | C++: limit polling threads in the sync server | C++ | In review | N/A |
| [L31](https://github.com/grpc/proposal/blob/master/L31-php-intercetor-api-change.md) | PHP interceptor API change | PHP | Approved | Equivalent: interceptors and `Layer` |
| [L32](https://github.com/grpc/proposal/blob/master/L32-node-channel-API.md) | Node.js Channel API | Node.js | Draft | N/A |
| [L33](https://github.com/grpc/proposal/blob/master/L33-node-checkServerIdentity-callback.md) | Exposing the checkServerIdentity callback in Node | Node.js | Draft | N/A |
| [L34](https://github.com/grpc/proposal/blob/master/L34-cpp-opencensus-span-api.md) | OpenCensus C++ Span API changes | C++ | Draft | N/A |
| [L35](https://github.com/grpc/proposal/blob/master/L35-node-getAuthContext.md) | Exposing the per-call authentication context data in Node | Node.js | Draft | N/A |
| [L38](https://github.com/grpc/proposal/blob/master/L38-objc-api-upgrade.md) | Proposal to A New gRPC Objective-C API | Objective-C | Final | N/A |
| [L39](https://github.com/grpc/proposal/blob/master/L39-core-remove-grpc-use-signal.md) | Remove grpc_use_signal from core surface API | C-core | Proposed | N/A |
| [L40](https://github.com/grpc/proposal/blob/master/L40-node-call-invocation-transformer.md) | gRPC Node Call Invocation Transformer API | Node.js | Draft | N/A |
| [L41](https://github.com/grpc/proposal/blob/master/L41-node-server-async-bind.md) | Asynchronous port binding method in Node Server API | Node.js | Draft | N/A |
| [L42](https://github.com/grpc/proposal/blob/master/L42-python-metadata-flags.md) | Surface 'wait-for-ready' setting in Python client | Python | In review | Equivalent: `wait_for_ready` in the service config and `CallConfig` |
| [L43](https://github.com/grpc/proposal/blob/master/L43-node-type-info.md) | Node Message Type Information | Node.js | Draft | N/A |
| [L44](https://github.com/grpc/proposal/blob/master/L44-python-rich-status.md) | New RPC Status API for Python | Python | Draft | Planned for 0.9.0 ([#31](https://github.com/mattisonchao/grpc-compio/issues/31), typed error details) |
| [L45](https://github.com/grpc/proposal/blob/master/L45-cpp-server-load-reporting.md) | C++ API changes for Server Load Reporting | C++ | Draft | Planned for 0.9.0 ([#88](https://github.com/mattisonchao/grpc-compio/issues/88)) |
| [L46](https://github.com/grpc/proposal/blob/master/L46-python-compression-api.md) | Python compression API | Python | Draft | Equivalent: per-client and per-message compression |
| [L48](https://github.com/grpc/proposal/blob/master/L48-node-metadata-options.md) | Node gRPC Metadata options | Node.js | Draft | N/A |
| [L49](https://github.com/grpc/proposal/blob/master/L49-objc-flow-control.md) | gRPC Objective-C Flow Control | Objective-C | Approved | N/A |
| [L50](https://github.com/grpc/proposal/blob/master/L50-objc-interceptor.md) | gRPC Objective-C Interceptor | Objective-C | Approved | Equivalent: interceptors and `Layer` |
| [L51](https://github.com/grpc/proposal/blob/master/L51-java-rm-nano-proto.md) | Java: Drop support for Protobuf's Javanano | Java | Final | N/A |
| [L52](https://github.com/grpc/proposal/blob/master/L52-core-static-method-host.md) | Static strings for `method` and `host` for the input to `grpc_channel_register_call()` | C-core | Approved | N/A |
| [L54](https://github.com/grpc/proposal/blob/master/L54-python-server-wait.md) | gRPC Python Server Wait API | Python | Approved | N/A |
| [L55](https://github.com/grpc/proposal/blob/master/L55-objc-global-interceptor.md) | Objective-C global interceptor | Objective-C | Approved | Equivalent: interceptors and `Layer` |
| [L56](https://github.com/grpc/proposal/blob/master/L56-objc-bazel-support.md) | gRPC Objective-C Bazel Build Support | Objective-C | Approved | N/A |
| [L57](https://github.com/grpc/proposal/blob/master/L57-csharp-new-major-version.md) | gRPC C# 2.x Release | C#/.NET | Approved | N/A |
| [L58](https://github.com/grpc/proposal/blob/master/L58-python-async-api.md) | Async API for gRPC Python | Python | Approved | N/A |
| [L59](https://github.com/grpc/proposal/blob/master/L59-core-allow-cppstdlib.md) | Allow C++ standard library in gRPC Core Library | C++ | Final | N/A |
| [L60](https://github.com/grpc/proposal/blob/master/L60-core-remove-custom-allocator.md) | Remove custom allocation function overrides from core surface API | C-core | Approved | N/A |
| [L62](https://github.com/grpc/proposal/blob/master/L62-core-call-credential-security-level.md) | gRPC security level negotiation between call credentials and channels | C-core | In review | N/A |
| [L63](https://github.com/grpc/proposal/blob/master/L63-core-call-credentials-debug-string.md) | CallCredentials DebugString API | C++ | In review | N/A |
| [L64](https://github.com/grpc/proposal/blob/master/L64-python-runtime-proto-parsing.md) | gRPC Python Runtime Proto Parsing | Python | Implemented | N/A |
| [L65](https://github.com/grpc/proposal/blob/master/L65-python-package-name.md) | Additional PyPI Packages for gRPC Python | Python | Approved | N/A |
| [L66](https://github.com/grpc/proposal/blob/master/L66-core-cancellation-status.md) | Core server RPCs will not report cancellation if completed with non-OK status | C-core | Approved | N/A |
| [L67](https://github.com/grpc/proposal/blob/master/L67-cpp-callback-api.md) | C++ callback-based asynchronous API | C++ | Proposed | N/A |
| [L68](https://github.com/grpc/proposal/blob/master/L68-core-callback-api.md) | Core callback-based completion queue | C-core | Approved | N/A |
| [L70](https://github.com/grpc/proposal/blob/master/L70-node-proto-loader-type-generator.md) | @grpc/proto-loader TypeScript Type Generator CLI Tool | Node.js | Final | N/A |
| [L72](https://github.com/grpc/proposal/blob/master/L72-core-google_default_credentials-extension.md) | Allow Call Credentials to be Specified in `grpc_google_default_credentials_create` | C-core | Draft | Not implemented: grpc-compio-google takes no call credentials of your own for ALTS connections; the hard-bound tokens of L126 are `alts_call_credentials` ([#134](https://github.com/mattisonchao/grpc-compio/issues/134)) |
| [L73](https://github.com/grpc/proposal/blob/master/L73-java-binderchannel.md) | BinderChannel for native cross-process communication on Android | Java | Ready for implementation | N/A |
| [L74](https://github.com/grpc/proposal/blob/master/L74-java-channel-creds.md) | Java: Channel and Server Credentials | Java | Implemented | N/A |
| [L75](https://github.com/grpc/proposal/blob/master/L75-core-remove-grpc-channel-ping.md) | Remove grpc_channel_ping from Core Surface API | C-core | Final | N/A |
| [L77](https://github.com/grpc/proposal/blob/master/L77-core-cpp-third-party-identity-support-for-call-credentials.md) | Core and C++ Third Party Identity Support for Call Credentials | C++ | Draft | N/A |
| [L78](https://github.com/grpc/proposal/blob/master/L78-python-rich-server-context.md) | Expose rich server context | Python | Draft | N/A |
| [L79](https://github.com/grpc/proposal/blob/master/L79-cpp-byte-buffer-slice-methods.md) | C++ API changes on ByteBuffer and Slice | C++ | Approved | N/A |
| [L80](https://github.com/grpc/proposal/blob/master/L80-cpp-async-response-reader-destruction.md) | API changes for `ClientAsyncResponseReaderInterface` destruction | C++ | Draft | N/A |
| [L84](https://github.com/grpc/proposal/blob/master/L84-cpp-call-failed-before-recv-message.md) | Add grpc_call_failed_before_recv_message() to C-core API | C++ | In review | N/A |
| [L86](https://github.com/grpc/proposal/blob/master/L86-aspect-based-python-bazel-rules.md) | Aspect-based Python Bazel Rules | Python | Draft | N/A |
| [L88](https://github.com/grpc/proposal/blob/master/L88-cpp-absl-status-conversions.md) | Provide conversions from grpc::Status to absl::Status and back again | C++ | In review | N/A |
| [L89](https://github.com/grpc/proposal/blob/master/L89-core-remove-grpc-insecure-channel-creation-api.md) | Remove grpc_insecure_channel_create and grpc_server_add_insecure_http2_port from Core Surface API | C-core | In review | N/A |
| [L91](https://github.com/grpc/proposal/blob/master/L91-improved-directory-support-for-python-bazel-rules.md) | Improved handling of subdirectories and external repositories for py_proto_library | Python | Draft | N/A |
| [L92](https://github.com/grpc/proposal/blob/master/L92-dotnet-grpc-web.md) | gRPC-Web in-process proxy and client for grpc-dotnet | C#/.NET | Approved | Planned: grpc-web ([#85](https://github.com/mattisonchao/grpc-compio/issues/85)) |
| [L93](https://github.com/grpc/proposal/blob/master/L93-node-securecontext-creds.md) | Add a new Node API to create credentials from a SecureContext | Node.js | Not set | N/A |
| [L94](https://github.com/grpc/proposal/blob/master/L94-core-eliminate-slice-interning.md) | Eliminate Slice Interning | C-core | Approved | N/A |
| [L95](https://github.com/grpc/proposal/blob/master/L95-python-reflection-client.md) | Python Reflection Client | Python | In review | Equivalent: grpc-compio-reflection |
| [L96](https://github.com/grpc/proposal/blob/master/L96-csharp-load-balancing.md) | .NET: Load balancing, connectivity and wait for ready in client | C#/.NET | Approved | Equivalent: load balancing, connectivity state and wait-for-ready |
| [L98](https://github.com/grpc/proposal/blob/master/L98-requiring-cpp14.md) | Requiring C++14 in gRPC Core/C++ Library | C++ | Approved | N/A |
| [L99](https://github.com/grpc/proposal/blob/master/L99-core-eliminate-corking.md) | C-Core Eliminate Corking | C-core | In review | N/A |
| [L100](https://github.com/grpc/proposal/blob/master/L100-core-narrow-call-details.md) | C-Core Narrow grpc_call_details | C-core | In review | N/A |
| [L101](https://github.com/grpc/proposal/blob/master/L101-core-remove-grpc_register_plugin.md) | C-Core Remove grpc_register_plugin | C-core | In review | N/A |
| [L102](https://github.com/grpc/proposal/blob/master/L102-cpp-version-macros.md) | New gRPC C++ version macros | C++ | Approved | N/A |
| [L103](https://github.com/grpc/proposal/blob/master/L103-core-move-insecure-creds-declaration.md) | C-core: Move function declarations for each credential type from `grpc/grpc_security.h` to its own header file | C-core | Ready for implementation | N/A |
| [L104](https://github.com/grpc/proposal/blob/master/L104-core-ban-recv-with-send-status.md) | C-core: Ban GRPC_OP_SEND_STATUS_FROM_SERVER in combination with recv ops | C-core | In review | N/A |
| [L105](https://github.com/grpc/proposal/blob/master/L105-python-expose-new-error-types.md) | Python Add New Error Types | Python | In review | Planned for 0.9.0 ([#31](https://github.com/mattisonchao/grpc-compio/issues/31), typed error details) |
| [L106](https://github.com/grpc/proposal/blob/master/L106-node-heath-check-library.md) | Node Heath Check Library 2.0 | Node.js | In review | Equivalent: grpc-compio-health |
| [L107](https://github.com/grpc/proposal/blob/master/L107-node-noop-start.md) | Node: Make `Server#start` a no-op | Node.js | In review | N/A |
| [L108](https://github.com/grpc/proposal/blob/master/L108-node-grpc-reflection-library.md) | Node.js Reflection Server Library | Node.js | In review | Equivalent: grpc-compio-reflection |
| [L109](https://github.com/grpc/proposal/blob/master/L109-node-server-unbind.md) | Node: Server API to unbind ports | Node.js | In review | Equivalent: graceful shutdown (`serve_with_shutdown`) |
| [L110](https://github.com/grpc/proposal/blob/master/L110-csharp-nullable-reference-types.md) | Handling of null reference types in C# code generation | C#/.NET | Draft | N/A |
| [L111](https://github.com/grpc/proposal/blob/master/L111-node-server-drain.md) | Node: Server API to drain connections on a port | Node.js | In review | Equivalent: graceful shutdown (`serve_with_shutdown`) |
| [L112](https://github.com/grpc/proposal/blob/master/L112-node-server-interceptors.md) | Node Server Interceptors | Node.js | In review | Equivalent: interceptors and `Layer` |
| [L113](https://github.com/grpc/proposal/blob/master/L113-core-remove-num-external-connectivity-watchers.md) | C-core: Remove `grpc_channel_num_external_connectivity_watchers()` | C-core | Implemented | N/A |
| [L114](https://github.com/grpc/proposal/blob/master/L114-node-server-connection-injection.md) | Node Server Connection Injection | Node.js | In review | Equivalent: `Router::serve_with_incoming`, `Listener::from_incoming` |
| [L115](https://github.com/grpc/proposal/blob/master/L115-core-refactor-generic-service-stub.md) | C-Core Refactor generic service and generic stub | C-core | Draft | N/A |
| [L116](https://github.com/grpc/proposal/blob/master/L116-core-loosen-max-pings-without-data.md) | C++-Core: Loosen behavior of `GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA` | C++ | Draft | Planned for 0.9.0 ([#90](https://github.com/mattisonchao/grpc-compio/issues/90)) |
| [L117](https://github.com/grpc/proposal/blob/master/L117-core-replace-gpr-logging-with-abseil-logging.md) | C-core: Replace gpr Logging with absl Logging | C++ | Final | N/A |
| [L118](https://github.com/grpc/proposal/blob/master/L118-core-remove-cronet.md) | Remove the Cronet transport from core | Objective-C | Draft | N/A |
| [L119](https://github.com/grpc/proposal/blob/master/L119-python-add-typing-to-sync-api.md) | Add Typing to gRPC Python Sync API | Python | Draft | N/A |
| [L120](https://github.com/grpc/proposal/blob/master/L120-requiring-cpp17.md) | Requiring C++17 in gRPC Core/C++ Library | C++ | Approved | N/A |
| [L121](https://github.com/grpc/proposal/blob/master/L121-removing-core-cpp-public-hdrs) | Deprecating and removing the `grpc++_public_hdrs` target | C++ | Draft | N/A |
| [L122](https://github.com/grpc/proposal/blob/master/L122-core-remove-gpr_atm_no_barrier_clamped_add.md) | Remove core function gpr_atm_no_barrier_clamped_add | C++ | Approved | N/A |
| [L125](https://github.com/grpc/proposal/blob/master/L125-python-absl-logging-support.md) | Python Abseil Logging Support | Python | Ready for implementation | N/A |
| [L126](https://github.com/grpc/proposal/blob/master/L126-core-add-alts-google-call-credentials.md) | C-core: Support ALTS Hard Bound Call Credentials in Google Default Credentials | C++ | In review | Implemented: `DefaultCredentialsBuilder::alts_call_credentials` (grpc-compio-google, `alts` feature, [#134](https://github.com/mattisonchao/grpc-compio/issues/134)): hard-bound Compute Engine tokens (`?transport=alts`) over ALTS connections |
| [L127](https://github.com/grpc/proposal/blob/master/L127-cpp-spiffe-root-provider.md) | C++: SPIFFE Bundle Map support in Root Providers | C++ | Implemented | Planned for 0.9.0 ([#45](https://github.com/mattisonchao/grpc-compio/issues/45)) |

### Process gRFCs (P)

These are about how the gRPC project is run; none applies to grpc-compio's code. [SECURITY.md](../../SECURITY.md) has our own vulnerability process (compare P4).

| gRFC | Title | Scope | Status |
|---|---|---|---|
| [P1](https://github.com/grpc/proposal/blob/master/P1-cloud-native.md) | Moving gRPC to the Cloud Native Computing Foundation (CNCF) and ASLv2 | gRPC project | Draft |
| [P3](https://github.com/grpc/proposal/blob/master/P3-grfcs-for-core-api-changes.md) | Require gRFCs for core API changes | gRPC project | Approved |
| [P4](https://github.com/grpc/proposal/blob/master/P4-grpc-cve-process.md) | gRPC CVE Process | gRPC project | Approved |
| [P5](https://github.com/grpc/proposal/blob/master/P5-jdk-version-support.md) | JDK Version Support Policy | gRPC project | Implemented |
| [P6](https://github.com/grpc/proposal/blob/master/P6-grpc-io-announce.md) | grpc-io-announce Mailing List | gRPC project | Implemented |
