<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" width="160" alt="grpc-compio logo">
  </picture>
</p>

<h2 align="center">grpc-compio</h2>

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux). Handlers run on the core that accepted the call, with no `Send` bound, over HTTP/2 and HTTP/3.

<p align="center">
  <a href="skills/README.md">Skills</a> | <a href="skills/getting-started/SKILL.md">Getting started</a> | <a href="skills/architecture/SKILL.md">Architecture</a> | <a href="https://docs.rs/grpc-compio">API</a> | <a href="https://github.com/mattisonchao/grpc-compio/releases">Releases</a>
</p>

<p align="center">
  <a href="https://crates.io/crates/grpc-compio"><img src="https://img.shields.io/crates/v/grpc-compio.svg" alt="crates.io"></a>
  <a href="https://docs.rs/grpc-compio"><img src="https://img.shields.io/docsrs/grpc-compio" alt="docs.rs"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml"><img src="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

### Why grpc-compio

Thread-per-core services keep their state on each core and never share it across threads. Existing Rust gRPC stacks run on tokio, hyper and tower and require `Send` handlers, so they don't fit that model. grpc-compio is built for it, on compio and io_uring:

- **Every core serves its own connections.** All cores listen on the same port (`SO_REUSEPORT`); a connection and its calls stay on the core that accepted it.
- **Handlers are plain `async fn` with no `Send` bound.** Per-core state lives in `Rc` and `RefCell`, without locks or atomics on the request path.
- **Core routing.** A call can carry a key (a shard, a tenant). The server runs it on the core that owns the key, handing it over through that core's inbox, and the call follows the key if ownership moves. The client routes too: `CoreAwareChannel` learns the server's placement and sends each call on a connection to the owning core, so the server never has to hand it over.
- **Flow control stays with the application.** Window capacity is released only when a handler takes a message, so one slow stream never stalls the others on its connection.

More in [the architecture overview](skills/architecture/SKILL.md).

### Compatibility

grpc-compio speaks the standard gRPC protocol over HTTP/2, and HTTP/3 (gRFC G2) where both sides support it. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust. See [compatibility](skills/reference/compatibility.md) for the matrix.

Platforms: Linux (x86_64 and arm64, io_uring with a polling fallback) and macOS (kqueue). Windows isn't supported yet: serving on every core relies on `SO_REUSEPORT`, and some transports are Unix-only.

### Features

Each row lists the gRFCs it implements.

| Feature | gRFC | Crate |
|---|---|---|
| Unary, client, server and bidirectional streaming | — | grpc-compio |
| Code generation from `.proto` | — | grpc-compio-build |
| Deadlines and cancellation | — | grpc-compio |
| Metadata, status codes and rich error details | — | grpc-compio |
| Compression (gzip, deflate, zstd) | — | grpc-compio |
| Flow control, keepalive and connection management | [A8], [A9], [A105] | grpc-compio |
| Retry and hedging | [A6] | grpc-compio |
| Service config | [A21], [A24] | grpc-compio |
| Name resolution and load balancing | [A1], [A42], [A48], [A50], [A56], [A58], [A62], [A68], [A76] | grpc-compio |
| Health checking | [A17], [A90] | grpc-compio-health |
| Reflection | [A15] | grpc-compio-reflection |
| Interceptors and layers | — | grpc-compio |
| TLS, credentials and authorization | [A54] | grpc-compio |
| OpenTelemetry metrics | [A66] | grpc-compio-otel |
| Channelz, admin services and binary logging | [A3], [A14], [A16], [A38] | grpc-compio-channelz, grpc-compio-logging |
| Custom backend metrics (ORCA) | [A51] | grpc-compio-orca |
| xDS, fault injection and RLS | [A27], [A28], [A29], [A30], [A31], [A32], [A33], [A36], [A37], [A39], [A40], [A41], [A44], [A46], [A47], [A52], [A53], [A55], [A60], [A63], [A64], [A71], [A74], [A75], [A82] | grpc-compio-xds, grpc-compio-fault, grpc-compio-rls |
| HTTP/3 over QUIC | [G2] | grpc-compio |
| Core routing (server and client) | — | grpc-compio |
| Overload protection | — | grpc-compio |
| Custom transports | — | grpc-compio |

Every gRFC, with partial support noted: [compatibility](skills/reference/compatibility.md#grfcs).

[A1]: https://github.com/grpc/proposal/blob/master/A1-http-connect-proxy-support.md
[A3]: https://github.com/grpc/proposal/blob/master/A3-channel-tracing.md
[A6]: https://github.com/grpc/proposal/blob/master/A6-client-retries.md
[A8]: https://github.com/grpc/proposal/blob/master/A8-client-side-keepalive.md
[A9]: https://github.com/grpc/proposal/blob/master/A9-server-side-conn-mgt.md
[A14]: https://github.com/grpc/proposal/blob/master/A14-channelz.md
[A15]: https://github.com/grpc/proposal/blob/master/A15-promote-reflection.md
[A16]: https://github.com/grpc/proposal/blob/master/A16-binary-logging.md
[A17]: https://github.com/grpc/proposal/blob/master/A17-client-side-health-checking.md
[A21]: https://github.com/grpc/proposal/blob/master/A21-service-config-error-handling.md
[A24]: https://github.com/grpc/proposal/blob/master/A24-lb-policy-config.md
[A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
[A28]: https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md
[A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
[A30]: https://github.com/grpc/proposal/blob/master/A30-xds-v3.md
[A31]: https://github.com/grpc/proposal/blob/master/A31-xds-timeout-support-and-config-selector.md
[A32]: https://github.com/grpc/proposal/blob/master/A32-xds-circuit-breaking.md
[A33]: https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md
[A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md
[A37]: https://github.com/grpc/proposal/blob/master/A37-xds-aggregate-and-logical-dns-clusters.md
[A38]: https://github.com/grpc/proposal/blob/master/A38-admin-interface-api.md
[A39]: https://github.com/grpc/proposal/blob/master/A39-xds-http-filters.md
[A40]: https://github.com/grpc/proposal/blob/master/A40-csds-support.md
[A41]: https://github.com/grpc/proposal/blob/master/A41-xds-rbac.md
[A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md
[A44]: https://github.com/grpc/proposal/blob/master/A44-xds-retry.md
[A46]: https://github.com/grpc/proposal/blob/master/A46-xds-nack-semantics-improvement.md
[A47]: https://github.com/grpc/proposal/blob/master/A47-xds-federation.md
[A48]: https://github.com/grpc/proposal/blob/master/A48-xds-least-request-lb-policy.md
[A50]: https://github.com/grpc/proposal/blob/master/A50-xds-outlier-detection.md
[A51]: https://github.com/grpc/proposal/blob/master/A51-custom-backend-metrics.md
[A52]: https://github.com/grpc/proposal/blob/master/A52-xds-custom-lb-policies.md
[A53]: https://github.com/grpc/proposal/blob/master/A53-xds-ignore-resource-deletion.md
[A54]: https://github.com/grpc/proposal/blob/master/A54-restrict-control-plane-status-codes.md
[A55]: https://github.com/grpc/proposal/blob/master/A55-xds-stateful-session-affinity.md
[A56]: https://github.com/grpc/proposal/blob/master/A56-priority-lb-policy.md
[A58]: https://github.com/grpc/proposal/blob/master/A58-client-side-weighted-round-robin-lb-policy.md
[A60]: https://github.com/grpc/proposal/blob/master/A60-xds-stateful-session-affinity-weighted-clusters.md
[A62]: https://github.com/grpc/proposal/blob/master/A62-pick-first.md
[A63]: https://github.com/grpc/proposal/blob/master/A63-xds-string-matcher-in-header-matching.md
[A64]: https://github.com/grpc/proposal/blob/master/A64-lrs-custom-metrics.md
[A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
[A68]: https://github.com/grpc/proposal/blob/master/A68-random-subsetting.md
[A71]: https://github.com/grpc/proposal/blob/master/A71-xds-fallback.md
[A74]: https://github.com/grpc/proposal/blob/master/A74-xds-config-tears.md
[A75]: https://github.com/grpc/proposal/blob/master/A75-xds-aggregate-cluster-behavior-fixes.md
[A76]: https://github.com/grpc/proposal/blob/master/A76-ring-hash-improvements.md
[A82]: https://github.com/grpc/proposal/blob/master/A82-xds-system-root-certs.md
[A90]: https://github.com/grpc/proposal/blob/master/A90-health-service-list-method.md
[A105]: https://github.com/grpc/proposal/blob/master/A105-max_concurrent_streams-connection-scaling.md
[G2]: https://github.com/grpc/proposal/blob/master/G2-http3-protocol.md

### Install

```toml
[dependencies]
grpc-compio = "0.7"
compio = { version = "0.19", features = ["macros"] }
prost = "0.14"

[build-dependencies]
grpc-compio-build = "0.7"
```

Optional features of `grpc-compio`: `tls` (rustls), `tls-webpki-roots` (bundled Mozilla roots; implies `tls`), `gzip`, `deflate` and `zstd` (compression), and `http3` (HTTP/3 over QUIC; implies `tls`). Each is off by default, so builds compile only what you use. `client` and `server` are on by default; to build one side only, set `default-features = false` and list `client` or `server` with `prost`, `io-uring` and `polling`. See [cargo features](skills/reference/cargo-features.md).

Next: [getting started](skills/getting-started/SKILL.md) builds a server and a client, and every [skill](skills/README.md) comes with runnable code.

### Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers building, testing and the pull request flow; the development rules are in [AGENTS.md](AGENTS.md). [STABILITY.md](STABILITY.md) says what each release may break, and [SECURITY.md](SECURITY.md) how to report a vulnerability privately.

### License

Copyright the grpc-compio authors. Licensed under the [Apache License, Version 2.0](LICENSE).

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
