# Feature map

The full set of components in a complete gRPC implementation, and when grpc-compio gets each one.

- **Reference:** gRPC C++ core (`grpc/grpc`, `src/core` and `src/cpp`). It is the most complete implementation, so it defines the list.
- **Cross-checked against:** grpc-go (`grpc/grpc-go`), the new grpc-rust `grpc` crate and tonic (both in `grpc/grpc-rust`).
- **Source:** the repositories' directory trees on 2026-12-18. A path means the component exists there. "–" means no such directory was found, not proof that it's absent.

Phases: **0.1** fundamentals · **0.2** core routing and platform basics · **0.3** reliability · **0.4** observability · **0.5** load-balancing policies · **0.6** xDS · **0.7** credentials and Google Cloud · **R** research.

## Call and transport

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| HTTP/2 transport | `ext/transport/chttp2` | `internal/transport` | hyper / hyper | 0.1 (h2 directly) |
| Unary, client, server, bidi streaming | `call` | `call.go`, `stream.go` | yes / yes | 0.1 |
| Status codes, rich error details | `lib` | `status`, `codes` | yes / yes | 0.1 |
| Metadata | `call` | `metadata` | yes / yes | 0.1 |
| Deadlines, cancellation | `call` | `call.go` | `client/deadline.rs` / yes | 0.1 |
| Message size limits | `ext/filters/message_size` | `rpc_util.go` | yes / yes | 0.1 |
| Flow control | `chttp2` (BDP) | `internal/transport` (BDP) | hyper / hyper | 0.1 (per-stream hold), adaptive BDP in 0.3 |
| Keep-alive (client and server, max age and idle) | `chttp2`, `ext/filters/channel_idle` | `keepalive` | `server/http2_config.rs` / partial | 0.1 (except the minimum client ping interval, which needs an h2 change) |
| Graceful shutdown | `server` | `server.go` | yes / yes | 0.1 |
| Connectivity state API (`state()`, wait for change) | `client_channel` | `connectivity` | – / – | 0.1 |
| Wait-for-ready | `client_channel` | `call.go` | `client/call_options.rs` / – | 0.1 |
| Channel idle mode | `ext/filters/channel_idle` | `internal/idle` | `client/idle.rs` / – | 0.3 |
| Unix domain sockets | `resolver/sockaddr` | `internal/transport/networktype` | `name_resolution/unix*.rs` / yes | 0.2 |
| In-process transport | `ext/transport/inproc` | `test/bufconn` (test only) | `inmemory` / – | 0.2 |
| HTTP CONNECT proxy | `handshaker` | `internal/proxyattributes` | `name_resolution/proxy_resolver.rs` / – | 0.3 |
| Compression (gzip, deflate, zstd) | `lib/compression` | `encoding/gzip` | `codec/compression` / yes | 0.2 |
| Chaotic-good transport (experimental, C++ only) | `ext/transport/chaotic_good` | – | – / – | R |
| HTTP/3 over QUIC (`compio-quic`) | – | – | – / – | 0.2 (experimental `http3` feature; gRFC G2, implemented only by grpc-dotnet; grpc-java via Cronet on Android; Rust: the experimental `tonic-h3`) |
| Mitigation engine | `mitigation_engine` | – | – / – | R (purpose to be checked) |

## API and extension points

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| Codegen from `.proto` | `src/compiler` | `cmd/protoc-gen-go-grpc` | `protoc-gen-grpc-rust` / tonic-build | 0.1 |
| Pluggable codec | – | `encoding` | `codec` / yes | 0.1 |
| Interceptors (client and server) | `filter` | `interceptor.go` | `*/interceptor.rs` / yes | 0.1 (async) |
| Call observer, stats handler | `telemetry` | `stats` | – / – | 0.1 (`CallObserver`) |
| Peer info, peer certificates | `call` | `peer` | – / yes | 0.1 |
| Tap (accept or reject a stream early, cheaply) | – | `tap` | – / – | 0.2 (part of `route_by`) |
| Core routing (thread-per-core, our own) | – | – | – / – | 0.2 |

## Service config and reliability

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| Service config (JSON, per method) | `service_config` | `serviceconfig` | `client/service_config` / – | 0.3 |
| Retry | `client_channel` | `stream.go` | – / – | 0.3 |
| Hedging | `client_channel` | – | – / – | 0.3 |
| Retry throttling | `client_channel` | yes | – / – | 0.3 |
| Connection backoff | `client_channel` | `backoff` | `name_resolution/backoff.rs` / yes | 0.1 |
| Fault injection | `ext/filters/fault_injection` | `xds` | – / – | 0.6 (configured by xDS) |

## Name resolution

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| Resolver API and registry | `resolver` | `resolver` | `name_resolution/registry.rs` / – | 0.1 (trait), 0.3 (registry by URI scheme) |
| Static list (passthrough) | `resolver/sockaddr` | `resolver/passthrough` | yes / yes | 0.1 |
| DNS | `resolver/dns` | `resolver/dns` | `name_resolution/dns` / – | 0.1 |
| Manual (tests) | `resolver/fake` | `resolver/manual` | test utils / – | 0.1 |
| xDS resolver | `resolver/xds` | `xds` | – / tonic-xds | 0.6 |
| Google C2P (direct path) | `resolver/google_c2p` | `xds/googledirectpath` | – / – | 0.7 |

## Load-balancing policies

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| pick_first | `load_balancing/pick_first` | `balancer/pickfirst` | yes / – | 0.1 |
| round_robin | `load_balancing/round_robin` | `balancer/roundrobin` | yes / tower p2c | 0.1 |
| LB API (picker, subchannels, registry) | `load_balancing` | `balancer`, `balancer/base` | yes / – | 0.1 (picker), 0.5 (full API and registry) |
| Child manager, graceful switch | `load_balancing` | `balancer` internals | yes / – | 0.5 |
| weighted_round_robin (ORCA-driven) | `weighted_round_robin` | `weightedroundrobin` | – / – | 0.5 |
| least_request | – | `leastrequest` | yes / – | 0.5 |
| ring_hash | `ring_hash` | `ringhash` | – / – | 0.5 |
| priority | `priority` | `xds` internals | yes / – | 0.5 |
| weighted_target | `weighted_target` | `weightedtarget` | yes / – | 0.5 |
| outlier_detection | `outlier_detection` | `xds` internals | – / – | 0.5 |
| Endpoint sharding, lazy, random subsetting | – | `endpointsharding`, `lazy`, `randomsubsetting` | `lazy.rs` / – | 0.5 |
| Autosharding | `autosharding` | `autosharding` | – / – | 0.5 |
| RLS (route lookup service) | `rls` | `rls` | grpc-rls / – | 0.6 |
| grpclb (deprecated) | `grpclb` | `grpclb` | – / – | R (deprecated upstream, only on request) |
| xDS cluster policies | `load_balancing/xds` | `xds` | – / – | 0.6 |

## Services

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| Health checking (`grpc.health.v1`), client-side health checks | `src/cpp/server/health` | `health` | – / tonic-health | 0.2 |
| Reflection (v1 and v1alpha) | `src/cpp/ext` | `reflection` | – / tonic-reflection | 0.2 |
| Channelz | `channelz` | `channelz` | – / – | 0.4 |
| Admin (channelz plus CSDS in one service) | `src/cpp/server/admin` | `admin` | – / – | 0.4 (0.6 for CSDS) |
| ORCA backend metrics (server and client) | `ext/filters/backend_metrics`, `src/cpp/server/orca` | `orca` | – / – | 0.4 |
| Load reporting (LRS) | `ext/filters/load_reporting` | `xds` | – / – | 0.6 |
| CSDS (xDS config dump) | `src/cpp/server/csds` | `xds/csds` | – / – | 0.6 |
| gRPC-Web | separate (Envoy) | separate | – / tonic-web | R |

## Observability

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| OpenTelemetry metrics (official names) | `src/cpp/ext/otel` | `stats/opentelemetry` | `xds-client-opentelemetry` / – | 0.4 |
| Tracing | `telemetry` | `trace.go` | – / tracing | 0.1 (tracing spans) |
| Logging (gRPC observability) | `ext/filters/logging` | `gcp/observability` | – / – | 0.4 |
| Binary logging | – | `binarylog` | – / – | 0.4 |
| Census (OpenCensus, legacy) | `ext/filters/census` | – | – / – | R (superseded by OpenTelemetry) |
| Profiling | – | `profiling` | – / – | R |

## Security and credentials

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| TLS, mutual TLS | `credentials/transport/ssl`, `tls` | `credentials/tls` | grpc-rustls / yes | 0.1 |
| Certificate reloading (advanced TLS) | `credentials/transport/tls` | `security/advancedtls` | – / – | 0.3 |
| Insecure, local credentials | `insecure`, `local` | `insecure`, `local` | `credentials/local.rs` / – | 0.1 (insecure), 0.3 (local) |
| Composite credentials | `composite` | yes | – / – | 0.3 |
| Call credentials (bearer, plugin) | `credentials/call/plugin` | `credentials` | `credentials/call.rs` / interceptor | 0.3 |
| JWT, OAuth2, STS token exchange | `call/jwt`, `oauth2`, `token_fetcher` | `credentials/jwt`, `oauth`, `sts` | – / – | 0.7 |
| Authorization policy (RBAC) | `ext/filters/rbac` | `authz` | – / – | 0.3 (static policy), 0.6 (from xDS) |
| xDS credentials | `credentials/transport/xds` | `credentials/xds` | – / – | 0.6 |
| ALTS | `credentials/transport/alts`, `tsi` | `credentials/alts` | grpc-alts / – | 0.7 |
| Google default, GCP service account, IAM, GDCH | `google_default`, `call/*` | `credentials/google` | grpc-google-cloud-auth / – | 0.7 |
| GCP authentication filter | `ext/filters/gcp_authentication` | – | – / – | 0.7 |

## xDS

| Component | C++ | Go | grpc-rust / tonic | Phase |
|---|---|---|---|---|
| xDS client (ADS, bootstrap) | `xds/xds_client` | `xds`, `xds/bootstrap` | xds-client / tonic-xds | 0.6 |
| xDS resolver, routing, cluster manager | `xds/grpc` | `xds` | – / tonic-xds | 0.6 |
| Stateful session affinity | `ext/filters/stateful_session` | `xds` | – / – | 0.6 |
| CSM observability (service mesh) | `src/cpp/ext/csm` | `stats/opentelemetry/csm` | – / – | 0.7 |

## Not features (test and tooling)

These come along with the phases that need them: interop client and server, run against C++, Go and Rust in both directions (DESIGN.md section 12); the C++ harnesses (`http2_client`, reconnect, stress, pre-stop, observability, xDS); ported test tables from C++, Go and Rust; h2spec; the benchmark harness (0.1 basic, 0.4 full, with C++'s `qps_worker` driver); test utilities (fake resolver, manual resolver, in-process transport).

## Phase summary

- **0.1 fundamentals:** h2 transport, the four call types, status, metadata, deadlines, cancellation, size limits, flow control, keep-alive, graceful shutdown, connectivity state, wait-for-ready, codegen, codec, async interceptors, `CallObserver`, tracing, peer info, TLS and mTLS, static and DNS resolvers, pick_first, round_robin, backoff, interop and benchmarks.
- **0.2 core routing and platform basics:** core routing (server, then client), tap, health, reflection, compression, Unix sockets, in-process transport, and HTTP/3 over QUIC as an experimental feature.
- **0.3 reliability:** service config, retry, hedging, retry throttling, channel idle, adaptive BDP windows, HTTP CONNECT proxy, resolver registry, call and composite credentials, local credentials, certificate reloading, static RBAC.
- **0.4 observability:** OpenTelemetry metrics, logging, binary logging, channelz, admin, ORCA.
- **0.5 load balancing:** full LB API and registry, child manager and graceful switch, weighted_round_robin, least_request, ring_hash, priority, weighted_target, outlier_detection, endpoint sharding, lazy, random subsetting, autosharding.
- **0.6 xDS:** xDS client, resolver, cluster policies, RLS, fault injection, stateful session, LRS, CSDS, xDS credentials, RBAC from xDS.
- **0.7 Google Cloud and token credentials:** ALTS, Google default credentials, JWT, OAuth2, STS, IAM, GDCH, GCP authentication filter, C2P resolver, CSM observability.
- **Research or on request:** chaotic-good transport, mitigation engine, grpclb, gRPC-Web, OpenCensus, profiling.

Crates: features from 0.4 on that pull heavy dependencies go in their own crates (`grpc-compio-xds`, `grpc-compio-otel`, `grpc-compio-gcp`, `grpc-compio-channelz`), so the core crate stays small.
