<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" width="160" alt="grpc-compio logo">
  </picture>
</p>

<h2 align="center">grpc-compio</h2>

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux). Handlers run on the core that accepted the call, with no `Send` bound, over HTTP/2 and HTTP/3.

<p align="center">
  <a href="docs/README.md">Documentation</a> | <a href="docs/getting-started/quickstart.md">Quickstart</a> | <a href="docs/architecture/overview.md">Architecture</a> | <a href="https://docs.rs/grpc-compio">API</a> | <a href="https://github.com/mattisonchao/grpc-compio/releases">Releases</a>
</p>

<p align="center">
  <a href="https://crates.io/crates/grpc-compio"><img src="https://img.shields.io/crates/v/grpc-compio.svg" alt="crates.io"></a>
  <a href="https://docs.rs/grpc-compio"><img src="https://img.shields.io/docsrs/grpc-compio" alt="docs.rs"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml"><img src="https://github.com/mattisonchao/grpc-compio/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/mattisonchao/grpc-compio/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

### Why grpc-compio

Thread-per-core services keep their state on each core and never share it across threads. Existing Rust gRPC stacks run on tokio, hyper and tower and require `Send` handlers, so they don't fit that model. grpc-compio is built for it, on compio and io_uring:

```mermaid
flowchart LR
    C[Clients] --> L0 & L1 & L2
    subgraph Core0[Core 0]
        L0[Listener] --> H0[Connections and handlers]
    end
    subgraph Core1[Core 1]
        L1[Listener] --> H1[Connections and handlers]
    end
    subgraph Core2[Core 2]
        L2[Listener] --> H2[Connections and handlers]
    end
    H0 -. "call for a key owned by core 2" .-> H2
```

- **Every core serves its own connections.** All cores listen on the same port (`SO_REUSEPORT`); a connection and its calls stay on the core that accepted it.
- **Handlers are plain `async fn` with no `Send` bound.** Per-core state lives in `Rc` and `RefCell`, without locks or atomics on the request path.
- **Core routing.** A call can carry a key (a shard, a tenant). The server runs it on the core that owns the key, handing it over through that core's inbox, and the call follows the key if ownership moves.
- **Flow control stays with the application.** Window capacity is released only when a handler takes a message, so one slow stream never stalls the others on its connection.

More in [the architecture overview](docs/architecture/overview.md).

### Compatibility

grpc-compio speaks the standard gRPC protocol over HTTP/2, and HTTP/3 (gRFC G2) where both sides support it. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust. See [compatibility](docs/reference/compatibility.md) for the matrix.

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
| Flow control (per-stream, released as the application reads) | Supported |
| Graceful shutdown | Supported |
| Message size limits | Supported |
| Compression (gzip, deflate, zstd) | Supported |
| Interceptors and call observers | Supported |
| Authentication: TLS and mutual TLS (rustls) | Supported |
| Name resolution: static and DNS | Supported |
| Load balancing: pick_first and round_robin | Supported |
| Health checking (`grpc-compio-health`) | Supported |
| Reflection (`grpc-compio-reflection`) | Supported |
| Transports: TCP, Unix domain sockets, in-process | Supported |
| HTTP/3 over QUIC (gRFC G2, `http3` feature) | Supported |
| Core routing (server) | Supported |
| Placement prediction (client core routing) | Planned |
| Service config, retry, hedging, retry throttling | Planned |
| Call and composite credentials, authorization policy | Planned |
| OpenTelemetry metrics, channelz, binary logging, custom backend metrics (ORCA) | Planned |
| More load-balancing policies (weighted round robin, ring hash, least request, outlier detection) | Planned |
| xDS | Planned |

### Install

```toml
[dependencies]
grpc-compio = "0.1"
compio = { version = "0.19", features = ["macros"] }
prost = "0.14"

[build-dependencies]
grpc-compio-build = "0.1"
```

Optional features of `grpc-compio`: `tls` (rustls), `gzip`, `deflate` and `zstd` (compression), and `http3` (HTTP/3 over QUIC; implies `tls`). Each is off by default, so builds compile only what you use.

Next: the [quickstart](docs/getting-started/quickstart.md) builds a server and a client, and [`examples/`](examples) has complete programs.

### Contributing

Issues and pull requests are welcome. Every change runs `cargo fmt`, `cargo clippy` and the test suite on compio and on the deterministic simulator (`RUSTFLAGS="--cfg grpc_compio_sim"`), as in [CI](.github/workflows/ci.yml).

### License

Copyright the grpc-compio authors. Licensed under the [Apache License, Version 2.0](LICENSE).

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
