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

Grouped as in gRPC's own guides.

| Feature | Status |
|---|---|
| Unary, server, client and bidirectional streaming | Supported |
| Code generation from `.proto` (`grpc-compio-build`, vendored `protoc`) | Supported |
| Metadata, status codes and rich error details | Supported |
| Deadlines and cancellation | Supported |
| Wait-for-ready, connection backoff | Supported |
| Keepalive, max connection idle and age | Supported |
| Flow control (per-stream, released as the application reads; adaptive BDP windows) | Supported |
| Graceful shutdown | Supported |
| Message size limits | Supported |
| Compression (gzip, deflate, zstd) | Supported |
| Interceptors and call observers | Supported |
| Authentication: TLS and mutual TLS (rustls), default trust roots (OS store, bundled Mozilla roots with `tls-webpki-roots`), TLS key logging | Supported |
| Name resolution: static and DNS | Supported |
| Custom name resolvers by scheme, HTTP CONNECT proxies | Supported |
| Load balancing: pick_first and round_robin | Supported |
| Health checking (`grpc-compio-health`), and client-side health checks (gRFC A17) | Supported |
| Reflection (`grpc-compio-reflection`) | Supported |
| Transports: TCP, Unix domain sockets, in-process | Supported |
| HTTP/3 over QUIC (gRFC G2, `http3` feature), served next to HTTP/2 with alt-svc discovery and fallback to HTTP/2 | Supported |
| Core routing (server), and tap: turn calls away before any work starts | Supported |
| Client core routing (`CoreAwareChannel`) | Supported |
| Service config, retry, hedging, retry throttling, channel idle | Supported |
| Call, composite and local credentials, certificate reloading, authorization policy (static RBAC) | Supported |
| Observability: OpenTelemetry metrics (gRFC A66, `grpc-compio-otel`), logging and binary logging (`grpc-compio-logging`), channelz and the admin service (`grpc-compio-channelz`), custom backend metrics (ORCA, `grpc-compio-orca`) | Supported |
| Load balancing: a public policy API and registry; weighted round robin (ORCA), least request, ring hash, priority, weighted target, outlier detection, endpoint sharding, lazy and random subsetting | Supported |
| Core-aware channel: placement discovery and refresh, groups of connections per core | Supported |
| xDS (`grpc-compio-xds`): resolver and cluster policies, load reporting (LRS), CSDS, xDS credentials, xDS-configured servers with RBAC; RLS (`grpc-compio-rls`) and fault injection (`grpc-compio-fault`) | Supported |
| Whole-call middleware: server and client layers (`Server::layer`, `Channel::layer`) and per-call message hooks (`CallHook`) | Supported |
| Authority override per channel and per call; per-message write options (no compression, last message) | Supported |
| HTTP/2 limits: metadata size (gRPC C++ soft/hard limits), HPACK table sizes, frame size | Supported |
| TLS default trust roots (`GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`, OS store, bundled `tls-webpki-roots`), TLS key logging | Supported |
| Custom transports: client connectors and servers fed by any stream of connections or handed-over sockets (HTTP/2) | Supported |
| Server overload protection: connection limit, per-connection call limit with a queue, load shedding (`RESOURCE_EXHAUSTED`) | Supported |
| Server keep-alive enforcement (gRFC A8), on by default | Supported |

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

Issues and pull requests are welcome. Run `just check` before sending a change: it runs formatting, clippy, the tests on compio and on the deterministic simulator, and the docs build. The full development rules are in [AGENTS.md](AGENTS.md).

### License

Copyright the grpc-compio authors. Licensed under the [Apache License, Version 2.0](LICENSE).

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
