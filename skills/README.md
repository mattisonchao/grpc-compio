# grpc-compio skills

Each skill is a folder with a `SKILL.md`: a short guide for one task, readable here on GitHub and loadable by coding agents. Skills with code carry it beside the guide as a workspace crate, so it builds and is tested in CI.

## Start here

| Skill | Use it to |
|---|---|
| [getting-started](getting-started/SKILL.md) | Install grpc-compio and run a first server and client (the helloworld example) |
| [streaming](streaming/SKILL.md) | Write the four kinds of call and understand flow control (the routeguide example) |
| [migrating-from-tonic](migrating-from-tonic/SKILL.md) | Port a tonic program: features, codegen, the per-slot model, interceptors instead of tower, and complete examples (TLS, streaming, interceptors, health, reflection, every slot) |

## Build services and clients

| Skill | Use it to |
|---|---|
| [server](server/SKILL.md) | Configure the server, serve on every slot, shut down, set keep-alive and limits |
| [client](client/SKILL.md) | Configure endpoints and channels, balance load, resolve names, follow connectivity, set deadlines |
| [health-and-reflection](health-and-reflection/SKILL.md) | Serve health checks and reflection, and have balanced clients skip unhealthy servers (gRFC A17) |
| [retries-and-service-config](retries-and-service-config/SKILL.md) | Give a channel a service config, retry and hedge failed calls, throttle retries, and hook calls with call filters |
| [load-balancing](load-balancing/SKILL.md) | Spread calls with a policy from service config (ring hash, weighted round robin, least request, priority, ...), or write and register your own |
| [slot-routing](slot-routing/SKILL.md) | Run each call on the slot that owns its key: `route_by` with your own Router and Placement, the hop and the `compio-owner-slot` hint, steering with SlotAwareChannel, and redirecting or forwarding calls for keys other servers own |
| [performance](performance/SKILL.md) | Tune for throughput, latency and memory: slots, io_uring or polling, buffer pools, HTTP/2 windows and frames, HTTP/3, slot routing and limits, with measured numbers |
| [errors-and-metadata](errors-and-metadata/SKILL.md) | Return statuses and rich error details, read and write metadata and trailers |
| [interceptors-and-observers](interceptors-and-observers/SKILL.md) | Run code around every call (check it, change its metadata and messages, end it early, open it again), find out who calls, and observe calls for metrics |
| [tls](tls/SKILL.md) | Serve and call over TLS and mutual TLS |
| [credentials-and-authorization](credentials-and-authorization/SKILL.md) | Send call and channel credentials, reload certificates, check server names, and authorize calls with RBAC policies |
| [compression](compression/SKILL.md) | Compress messages with gzip, deflate or zstd |
| [transports](transports/SKILL.md) | Use TCP, Unix domain sockets, the in-process transport, your own byte streams (connectors, incoming streams, handed-over sockets) or HTTP/3 (the custom-transport example) |
| [grpc-web](grpc-web/SKILL.md) | Serve browsers with grpc-web over HTTP/1.1 or HTTP/2, with CORS (grpc-compio-web) |
| [http-server](http-server/SKILL.md) | Serve plain HTTP/1.1 beside gRPC: `/metrics`, status pages and admin endpoints with `HttpServer`, sharing `authenticate` with the gRPC server |
| [tracing](tracing/SKILL.md) | Follow calls and connections in `tracing` spans |
| [observability](observability/SKILL.md) | Export OpenTelemetry metrics, inspect live state with channelz, log calls (binary and structured logs), and report backend load with ORCA |
| [client-metrics](client-metrics/SKILL.md) | Record per-call client metrics by wrapping a channel (go-grpc-prometheus's grpc_client_* names in the example) |

## Understand and test

| Skill | Use it to |
|---|---|
| [architecture](architecture/SKILL.md) | Understand slots, the life of a call, flow control, the owner model and the crates |
| [testing](testing/SKILL.md) | Test on compio-sim (seeds, replay and faults), run interop and benchmarks |

## Reference

| Page | What it lists |
|---|---|
| [cargo features](reference/cargo-features.md) | Every cargo feature and what it enables |
| [compatibility](reference/compatibility.md) | Protocol compatibility and the interop test matrix |

API documentation for every crate is on [docs.rs](https://docs.rs/grpc-compio).
