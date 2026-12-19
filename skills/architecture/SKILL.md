---
name: architecture
description: How grpc-compio works inside: one runtime per core, the life of a call, flow control, deadlines, shutdown and testing. Use when reasoning about behaviour or performance.
---

# Architecture

How grpc-compio works, and what you can rely on when you build on it.

## One runtime and one thread per core

compio runs one runtime on each thread, and grpc-compio follows that model:

- Each core accepts its own connections. With `ListenerOptions::reuse_port`, every core binds its own socket on the same port and the kernel spreads connections across them (Linux).
- A connection stays on the core that accepted it, for its whole life. Its HTTP/2 state, its calls and their handlers all run there.
- Handlers are plain `async fn` with no `Send` bound, so they can hold per-core state in `Rc` and `RefCell` without locks.

Nothing on the request path is shared between cores. `Status` stays `Send + Sync`, so results can still be passed between cores when your application wants to.

## Crates

- `grpc-compio`: the framework. Core types (`Request`, `Response`, `Status`, `MetadataMap`), codecs, the server and the client.
- `grpc-compio-build`: code generation from `.proto` files, as tonic-build.

The API is similar to tonic's, so tonic users find the same names, and differs where the per-core model needs it. The main differences:

- no `Send` bounds,
- native `async fn` in service traits,
- serving is per core,
- no tower layers.

## A call on the server

1. The core's listener accepts a TCP connection and starts HTTP/2 on it (h2).
2. Each new stream's request headers are checked the way grpc-go checks them: method `POST`, a gRPC `content-type`, a valid `grpc-timeout`, valid binary metadata, a supported `grpc-encoding`. A bad request gets the same HTTP status and gRPC code grpc-go would give.
3. The router picks the service by the `/package.Service/` part of the path. An unknown service or method ends with `Unimplemented`.
4. The call runs as its own task on the same core.
5. The response is headers, then messages, then trailers with `grpc-status`. A call that ends before sending a message gets a single header block (Trailers-Only).

### Flow control

Request data is read off the connection as it arrives, but HTTP/2 window space is given back to the client only when your handler takes a message. So:

- a handler that stops reading holds back only its own stream, after one stream window of data,
- other calls on the same connection keep flowing,
- a message larger than the window still arrives while your handler is waiting for it.

Defaults: 1 MiB per stream and 16 MiB per connection, so about 15 streams can be held back before a connection stalls. Both are configurable on `Server::builder()`.

### Deadlines and cancellation

- A call's deadline comes from the client's `grpc-timeout`, capped by `Server::timeout` if you set one. Handlers can read it with `Request::deadline()`.
- When the deadline passes, the handler's future is dropped and the client gets `DeadlineExceeded`.
- When the client resets the call or the connection breaks, the handler's future is dropped. Put cleanup in `Drop` if a handler holds resources.

### Shutdown

`serve_with_shutdown` and `serve_with_listener` take a shutdown future. When it completes:

- the listener closes,
- every client gets an HTTP/2 GOAWAY,
- the call returns once the calls in flight have finished.

## Transports

HTTP/2 comes from the `h2` crate, over TCP, TLS (rustls), Unix domain sockets, or an in-process pipe. All transport code sits behind one internal interface, so further transports can be added without changing the layers above. HTTP/3 over QUIC (gRFC G2) is available behind the experimental `http3` feature.

## State ownership

Every piece of connection and core state has one owner. Its logic is a state machine with no I/O: events and the current time go in, actions come out, and a thin task per owner carries them out. Other tasks reach an owner through a small command queue on the same core, or read an immutable snapshot it publishes, so hot paths never wait on it. Cores talk to each other only through their inboxes.

## Testing

Every test runs twice:

- on compio with real sockets (both the io_uring and the polling driver in CI),
- on a deterministic runtime, built with `RUSTFLAGS="--cfg grpc_compio_sim"`. It runs every task on one thread, in an order chosen by a seed. Time is virtual and the network is simulated, with latency, partial reads, partitions and resets.

A failing seed is printed, and `GRPC_COMPIO_SIM_SEED=<seed>` replays it exactly.

Compatibility is checked against the official implementations (C++, Go, Rust) with gRPC's interop test cases.

## Status

| Area | State |
|---|---|
| Core types, codec (prost) | Done |
| Server and client: all call kinds, deadlines, cancellation, keep-alive, shutdown | Done |
| Code generation | Done |
| Serving on every core | Done |
| Interceptors and call observers | Done |
| Load balancing (static, DNS, pick_first, round_robin) | Done |
| Unix sockets, in-process transport | Done |
| Health and reflection services | Done |
| Interop against C++, Go and Rust | Running |
| TLS, compression, trailing metadata, connection scaling | Done |
| Service config parsing and retry rules | Done (not yet applied to calls) |
| Core routing (placement, server hand-off) | Done |
| OpenTelemetry metrics | Done |
| HTTP/3 (experimental) | Done |
| Retries on calls | In progress |
