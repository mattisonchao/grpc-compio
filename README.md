<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" width="160" alt="grpc-compio logo">
  </picture>
</p>

<h2 align="center">grpc-compio</h2>

A gRPC framework for [compio]'s thread-per-core runtime (io_uring on Linux). Handlers run on the slot that accepted the call, with no `Send` bound, over HTTP/2 and HTTP/3.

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

Thread-per-core services keep their state on each slot and never share it across threads. Existing Rust gRPC stacks run on tokio, hyper and tower and require `Send` handlers, so they don't fit that model. grpc-compio is built for it, on compio and io_uring:

- **Every slot serves its own connections.** All slots listen on the same port (`SO_REUSEPORT`); a connection and its calls stay on the slot that accepted it.
- **Handlers are plain `async fn` with no `Send` bound.** Per-slot state lives in `Rc` and `RefCell`, without locks or atomics on the request path.
- **Slot routing.** With `route_by`, the server runs each call on the slot that owns its key (a shard, a tenant), using your own `Router` and `Placement`, and names that slot in a `compio-owner-slot` header. `SlotAwareChannel` learns it and opens a connection steered to that slot, with `CONNECT slot-K` on HTTP/2 or a connection ID naming the slot on HTTP/3, so later calls skip the hop.
- **Across servers too.** A placement can answer that another server owns a key (`Lookup::Remote`). The server then redirects the client there, or forwards the call itself (`Server::remote_calls`). `SlotAwareChannel` starts from a few `seeds`, follows the redirects and remembers each key range's server, so clients need no assignment feed of their own.
- **Flow control stays with the application.** Window capacity is released only when a handler takes a message, so one slow stream never stalls the others on its connection.

More in [the architecture overview](skills/architecture/SKILL.md).

### Compatibility

grpc-compio speaks the standard gRPC protocol over HTTP/2, and HTTP/3 (gRFC G2) where both sides support it. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust. See [compatibility](skills/reference/compatibility.md) for the matrix.

#### Platforms

What CI runs on each push to main (pull requests run Linux x86_64 only). `just platforms` checks that this table and CI's runners agree.

| Platform | CI runner | What CI runs |
|---|---|---|
| Linux x86_64 | `ubuntu-latest` | every feature; compio's polling driver alone; the MSRV; the sim e2e scenarios (64 seeds per push, 10,000 nightly) and the workspace build on the simulator |
| Linux arm64 | `ubuntu-24.04-arm` | every feature; the sim e2e scenarios (64 seeds) and the workspace build on the simulator |
| macOS arm64 | `macos-latest` | every feature |
| Windows | — | not supported yet: serving on every slot relies on `SO_REUSEPORT`, and `unix:` targets are Unix-only |

Linux only:

- compio's io_uring driver (the `io-uring` feature). macOS uses polling (kqueue).
- Spreading connections across the per-slot listeners of `Slots`: Linux's `SO_REUSEPORT` balances them, macOS's doesn't.
- HTTP/3 connection-ID steering (`Slots` with `Server::http3`): the classic BPF program that sends each datagram to the slot its connection ID names. Elsewhere datagrams are hashed, so an HTTP/3 connection doesn't survive its client's address changing, and a steering client can't pick its slot.

### Features

| | Feature | gRFC | Crate |
|:-:|---|---|---|
| ✅ | Unary and streaming calls, code generation | — | grpc-compio, grpc-compio-build |
| ✅ | Deadlines, cancellation, metadata, rich error details | — | grpc-compio, grpc-compio-types |
| ✅ | Compression: gzip, deflate, zstd | — | grpc-compio |
| ✅ | Keepalive, flow control, connection management | [A8], [A9], [A105] | grpc-compio |
| ✅ | Retry and hedging | [A6] | grpc-compio |
| ✅ | Service config, name resolution, load balancing | [A21], [A24], [A61], [A62], [A42], [A58] | grpc-compio |
| ✅ | Health checking and reflection | [A17], [A90], [A15] | grpc-compio-health, grpc-compio-reflection |
| ✅ | TLS, credentials, pluggable authentication | [A54] | grpc-compio |
| ✅ | Google credentials: application default, Compute Engine, service account JWT, refresh token, STS, identity tokens | — | grpc-compio-google |
| ✅ | ALTS (Google Cloud transport security) | — | grpc-compio-alts |
| ✅ | Authorization policies | [A43] | grpc-compio |
| ✅ | Observability: OpenTelemetry, channelz, binary logging, ORCA | [A66], [A78], [A79], [A45], [A96], [A14], [A16], [A51] | grpc-compio-otel, grpc-compio-channelz, grpc-compio-logging, grpc-compio-orca |
| ✅ | xDS, fault injection, RLS | [A27], [A28], [A36], [A57], [A81], [A33] | grpc-compio-xds, grpc-compio-fault, grpc-compio-rls |
| ✅ | grpclb, with balancers from DNS SRV records | [A26], [A5] | grpc-compio-grpclb, grpc-compio |
| ✅ | HTTP/3 over QUIC | [G2] | grpc-compio |
| ✅ | grpc-web for browsers, over HTTP/1.1 and HTTP/2, with CORS | — | grpc-compio-web |
| ✅ | Interceptors, overload protection, custom transports | — | grpc-compio |
| ⭐ | Slot routing (server and client), bridges between servers in one process over HTTP/2, HTTP/3 and HTTP/1.1 | — | grpc-compio |
| ⭐ | Route-based discovery across servers: redirects that clients follow and cache by key range, or forwarding | — | grpc-compio |

✅ supported · ⭐ only in grpc-compio · [every gRFC, with notes](skills/reference/compatibility.md#grfcs)

[A5]: https://github.com/grpc/proposal/blob/master/A5-grpclb-in-dns.md
[A6]: https://github.com/grpc/proposal/blob/master/A6-client-retries.md
[A8]: https://github.com/grpc/proposal/blob/master/A8-client-side-keepalive.md
[A9]: https://github.com/grpc/proposal/blob/master/A9-server-side-conn-mgt.md
[A14]: https://github.com/grpc/proposal/blob/master/A14-channelz.md
[A15]: https://github.com/grpc/proposal/blob/master/A15-promote-reflection.md
[A16]: https://github.com/grpc/proposal/blob/master/A16-binary-logging.md
[A17]: https://github.com/grpc/proposal/blob/master/A17-client-side-health-checking.md
[A21]: https://github.com/grpc/proposal/blob/master/A21-service-config-error-handling.md
[A24]: https://github.com/grpc/proposal/blob/master/A24-lb-policy-config.md
[A26]: https://github.com/grpc/proposal/blob/master/A26-grpclb-selection.md
[A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
[A28]: https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md
[A33]: https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md
[A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md
[A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md
[A43]: https://github.com/grpc/proposal/blob/master/A43-grpc-authorization-api.md
[A45]: https://github.com/grpc/proposal/blob/master/A45-retry-stats.md
[A51]: https://github.com/grpc/proposal/blob/master/A51-custom-backend-metrics.md
[A54]: https://github.com/grpc/proposal/blob/master/A54-restrict-control-plane-status-codes.md
[A57]: https://github.com/grpc/proposal/blob/master/A57-xds-client-failure-mode-behavior.md
[A58]: https://github.com/grpc/proposal/blob/master/A58-client-side-weighted-round-robin-lb-policy.md
[A61]: https://github.com/grpc/proposal/blob/master/A61-IPv4-IPv6-dualstack-backends.md
[A62]: https://github.com/grpc/proposal/blob/master/A62-pick-first.md
[A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
[A78]: https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md
[A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
[A81]: https://github.com/grpc/proposal/blob/master/A81-xds-authority-rewriting.md
[A90]: https://github.com/grpc/proposal/blob/master/A90-health-service-list-method.md
[A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md
[A105]: https://github.com/grpc/proposal/blob/master/A105-max_concurrent_streams-connection-scaling.md
[G2]: https://github.com/grpc/proposal/blob/master/G2-http3-protocol.md

### Install

```toml
[dependencies]
grpc-compio = "0.13"
compio = { version = "0.19", features = ["macros"] }
prost = "0.14"

[build-dependencies]
grpc-compio-build = "0.13"
```

Optional features of `grpc-compio`: `tls` (rustls), `tls-webpki-roots` (bundled Mozilla roots; implies `tls`), `tls-aws-lc` (the aws-lc-rs provider for post-quantum key exchange and FIPS; implies `tls`), `gzip`, `deflate` and `zstd` (compression), `http3` (HTTP/3 over QUIC; implies `tls`), and `http1` (HTTP/1.1 for requests an `HttpAdapter` translates, such as grpc-web). Each is off by default, so builds compile only what you use. `client` and `server` are on by default; to build one side only, set `default-features = false` and list `client` or `server` with `prost`, `io-uring` and `polling`. See [cargo features](skills/reference/cargo-features.md).

Next: [getting started](skills/getting-started/SKILL.md) builds a server and a client, and every [skill](skills/README.md) comes with runnable code.

### Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers building, testing and the pull request flow; the development rules are in [AGENTS.md](AGENTS.md). [STABILITY.md](STABILITY.md) says what each release may break, and [SECURITY.md](SECURITY.md) how to report a vulnerability privately.

### License

Copyright the grpc-compio authors. Licensed under the [Apache License, Version 2.0](LICENSE).

[tonic]: https://github.com/hyperium/tonic
[compio]: https://github.com/compio-rs/compio
