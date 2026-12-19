# Changelog

All notable changes are recorded here. The crates share one version.

## Unreleased

- Workspace and CI.
- Runtime seam (`rt`) over compio with io_uring and polling drivers, and a deterministic runtime for tests (`--cfg grpc_compio_sim`): seeded scheduling, virtual time, a simulated network with faults, seed replay.
- Codec: `Codec`/`Encoder`/`Decoder` without `Send`, `ProstCodec` (default `prost` feature), gRPC framing with a zero-copy `MessageDeframer`, `encode_message`/`decode_message`, and grpc-go-compatible `grpc-timeout` parsing.
- Core types with tonic-like names and no `Send` bounds, tower, hyper or tokio runtime: `MetadataMap` and friends, `Status`/`Code`, `Request`/`Response`/`Extensions`, `CancellationHandle`. New on `Request`: `deadline`, `set_wait_for_ready`/`wait_for_ready`, and transport-neutral `local_addr`/`remote_addr`.
- `include_proto!` and the `codegen` module of re-exports used by generated code.
- `grpc-compio-build`: `configure().build_server(..).codec_path(..).compile_protos(..)` generates, per service, a trait of native `async fn` methods with no `Send` bounds (associated stream types for streaming responses) and a `FooServer<T>` implementing `NamedService` and `Service`.
- `grpc-compio-build` uses a vendored `protoc` (`protoc-bin-vendored`), so no system `protoc` is needed; `PROTOC` overrides it.
- Tests of a generated server (unary, client streaming, server streaming, bidirectional) on compio and the deterministic runtime.
- `grpc-compio-build` generates clients: `FooClient<T: GrpcService>` with `connect`, `new`, the message size limits, and `&self` methods for every kind of call. `build_client` defaults to `true`, as in tonic-build; `build_transport(false)` leaves out `connect`.
- `examples` workspace crate (not published): helloworld and routeguide servers and clients built with `grpc-compio-build`.
- Server: `Server::builder()`, `Router` and `Listener` (with `reuse_port` and a socket hook), request checks matching grpc-go, unary and all streaming calls through `server::Grpc`, deadlines (`grpc-timeout`, `Server::timeout`), cancellation on client reset, per-stream flow control and graceful shutdown. Streaming responses send their headers as soon as the handler returns.
- Client: `Endpoint` and `Channel` with lazy dialing, gRPC connection backoff, wait-for-ready, deadlines (`Request::set_timeout`, `Endpoint::timeout`), cancellation by dropping the response, and the four call kinds through `client::Grpc` with `&self`.
- Keep-alive and connection limits: HTTP/2 keep-alive pings on server and client, `max_connection_idle`, `max_connection_age` and `max_connection_age_grace`.
- `transport::serve_per_core`: one thread and one compio runtime per core, each with its own `SO_REUSEPORT` socket on the same port.
- Transports: Unix domain sockets (`Listener::bind_unix`, `unix:` endpoints) and an in-process transport (`Listener::in_process`).
- Load balancing: `Resolver` (static and DNS), `pick_first` and `round_robin`, `Channel::balance_list` and `Channel::balance_with`.
- `grpc-compio-health` (grpc.health.v1 `Check` and `Watch`, with a `HealthReporter` shared across cores) and `grpc-compio-reflection` (v1 and v1alpha).
- Core routing building blocks (`grpc_compio::routing`): the `Placement` trait, `HashPlacement` (`jump_hash(mix64(key), n)`, with checked-in golden vectors), `BucketPlacement`, and `CoreGroup` with a `Send` inbox per core.
- Interop harness (`interop/`, `scripts/interop/`): grpc-compio's interop client and server against gRPC C++, grpc-go, tonic and grpc-rust in both directions, and ports of gRPC C++'s core end-to-end scenarios as tests.
- Interceptors and call observers (`grpc_compio::service`): an async `Interceptor` taking `&self` (tonic-style `Fn` closures still work), `InterceptedService` for servers and for channels, and generated `FooServer::with_interceptor`/`FooClient::with_interceptor`. `Server::builder().observer(..)` takes a `CallObserver` whose `CallSpan` sees each call's start (method, metadata, peer, call type), its messages, and its end exactly once with the status (`DeadlineExceeded` for deadlines, `Cancelled` for client resets) and the time it took.
- TLS with rustls behind the `tls` feature: `Server::builder().tls_config(..)`, `Endpoint::tls_config(..)`, `https` endpoints, ALPN `h2`, and mutual TLS (`client_ca_root`, `client_auth_optional`).
- Compression: gzip, deflate and zstd for requests and responses, with `grpc-encoding` and `grpc-accept-encoding` negotiation.
- Trailing metadata on successful calls: `Response::set_trailers`/`trailers_mut`/`trailers` on the server. On the client, unary and client-streaming responses expose the trailers in `Response::trailers` and also merge them into the metadata.
- `Endpoint::max_connections`: opens more connections when the server's MAX_CONCURRENT_STREAMS is reached (gRFC A105 `maxConnectionsPerSubchannel`; default 1, at most 10).
- Service config (`client::service_config`): parsing and validation of per-method timeout, waitForReady, message size limits, and retry and hedging policies. Also the gRFC A6 retry rules as pure state: backoff with jitter, server pushback, retry and hedging decisions, and the retry throttling token bucket. Not yet applied to calls.
- Benchmarks (`benches/`): a load generator and server for grpc-compio, with a tonic baseline; results in `benches/RESULTS.md`.
- Core routing on the server: `Server::builder().core_group(&group, me).route_by(placement, key_fn)` runs each call on the core that owns its route key, handing it to the owner's inbox. Deadlines, cancellation, flow control and streaming work across the hand-off, and a call whose key has moved is bounced back to the core that accepted it, which tries again; after 4 hand-offs it fails with `Unavailable`.
- `grpc-compio-otel`: OpenTelemetry metrics with gRFC A66 names: `OtelObserver` for servers and `OtelChannel` for clients. The server size histograms count messages for now.
- Client: `ClientStream::on_end`, a hook run exactly once when a call ends, with its final status.
- Streaming performance: a stream's messages are encoded into one reused buffer, and small messages are batched into shared DATA frames on both client and server. A sender waits once about 32 KiB is queued and sends as the HTTP/2 window allows, so a stalled stream holds about its window's worth of memory instead of growing without bound. Server streaming of small messages is 5–18× faster than before.
- `Responses::send` on the server queues the message and returns; queued messages go out before the call's status.
- Experimental gRPC over HTTP/3 behind the `http3` feature, on compio-quic: `Router::serve_http3`, `serve_http3_with_shutdown` and `serve_http3_with_socket` with `Server::tls_config` (ALPN `h3`), and `Endpoint::http3(true)` with `Endpoint::tls_config` on the client, including in balanced channels. HTTP/3 calls run on the core whose connection they arrived on; they are not handed to another core by core routing.
- Core types (`Status`, `Code`, `Request`, `Response`, `MetadataMap` and friends), the codec and `grpc-compio-build` are original code. Behaviour changes: `Status::from_header_map` no longer panics on invalid `grpc-status-details-bin`; `Request::set_timeout(Duration::MAX)` sends the largest representable timeout instead of panicking; `with_extended_rust_types` matches exact type names; `MetadataMap` merging keeps both values when a name appears twice.
- Server internals follow the core model: each core's accept loop and each HTTP/2 connection are sans-IO state machines (keep-alive, max connection idle, age and grace, GOAWAY, shutdown) driven by thin tasks. No behaviour change; keep-alive and idle behaviour is now deterministic under the simulator.
