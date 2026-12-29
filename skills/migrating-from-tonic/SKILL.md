---
name: migrating-from-tonic
description: Port a tonic program to grpc-compio. Covers Cargo features, codegen (tonic-build to grpc-compio-build), types and builders that keep their names, the per-slot !Send model (Rc and Cell instead of Arc and Mutex, one Channel per slot), serving on every slot, interceptors (tonic's name with another signature) instead of a tower stack too, the runtime (tokio to compio), what has no equivalent, and complete examples for TLS, streaming, interceptors, health, reflection and the per-slot server. Use when moving code from tonic, or when you know tonic and want the grpc-compio way.
---

# Migrating from tonic

grpc-compio keeps tonic's names wherever tonic has the item: `Request`, `Response`, `Status`, `Code`, `MetadataMap`, `Streaming`, `Endpoint`, `Channel`, `Server::builder()`, the generated `FooClient` and `FooServer`, and most builder methods. Porting usually means changing the imports, the runtime and the code that relies on `Send`. The design is what differs: each slot runs its own compio runtime, and a call stays on the slot that accepted its connection. Nothing needs to be `Send`, and nothing is shared between slots unless you share it.

The complete examples live next to this guide in `skills/migrating-from-tonic` (crate `skill-migrating-from-tonic`). Each one is a tonic program ported, with its server and client in one `run()` that checks what the client gets. Each module's docs open with a tonic → grpc-compio table.

| Example | Shows |
|---|---|
| [`streaming`](src/streaming.rs) | the four kinds of call; `futures` channels in place of tokio's `mpsc` and `ReceiverStream` |
| [`tls`](src/tls.rs) | mutual TLS: `ServerTlsConfig`, `ClientTlsConfig`, `Request::peer_certs` |
| [`interceptors`](src/interceptors.rs) | a server `Interceptor` with a `CallHook`, and a client's as a closure, on one client and on a channel, in place of a tower stack |
| [`health`](src/health.rs) | `HealthReporter` in place of `tonic_health::server::health_reporter()` |
| [`reflection`](src/reflection.rs) | the reflection service, from the descriptor set `build.rs` writes |
| [`per_slot`](src/per_slot.rs) | serving on every slot: a closure run on each instead of one `serve` on a multi-threaded runtime |

The service they all serve is [`echo.rs`](src/echo.rs). To run them:

```sh
cargo run -p skill-migrating-from-tonic            # all of them
cargo run -p skill-migrating-from-tonic -- tls     # one, by name
cargo test -p skill-migrating-from-tonic           # the same, as tests
```

## Cargo

```toml
[dependencies]
grpc-compio = { version = "0.14", features = ["tls"] }   # was: tonic = { version = "0.14", features = ["tls-ring"] }
prost = "0.14"                                          # was: prost, plus tonic-prost
compio = { version = "0.19", features = ["macros"] } # was: tokio = { features = ["macros", "rt-multi-thread"] }

[build-dependencies]
grpc-compio-build = "0.14"                               # was: tonic-build / tonic-prost-build
```

| tonic feature | grpc-compio feature |
|---|---|
| `transport`, `channel`, `server`, `router` | `client`, `server` (both on by default) |
| `codegen` | always on |
| `prost` (the `tonic-prost` crate) | `prost` (on by default) |
| `tls-ring` | `tls` (rustls on ring) |
| `tls-native-roots` | part of `tls` (`ClientTlsConfig::with_native_roots`, and the default roots) |
| `tls-webpki-roots` | `tls-webpki-roots` (`ClientTlsConfig::with_webpki_roots`) |
| `tls-aws-lc` | none: build a rustls config on aws-lc and pass it to `ServerTlsConfig::from_rustls` / `ClientTlsConfig::from_rustls` |
| `gzip`, `deflate`, `zstd` | the same names |
| — | `http3`, and the compio drivers `io-uring` and `polling` |

The companion crates follow the same pattern: tonic-health → grpc-compio-health, tonic-reflection → grpc-compio-reflection, tonic-types → grpc-compio-types. [cargo features](../reference/cargo-features.md) lists them all.

## Codegen

`grpc_compio_build::configure()` takes tonic-build's settings with the same names: `build_client`, `build_server`, `build_transport`, `out_dir`, `extern_path`, `file_descriptor_set_path`, `type_attribute` and the other attributes, `codec_path`, `compile_well_known_types`, `generate_default_stubs`, `emit_package`, `compile_protos`, `compile_with_config`, `compile_fds`. `CodeGenBuilder` and the `Service`/`Method` traits keep tonic-build 0.14's shape for hand-made services. Two differences:

- `protoc` is vendored, so there's nothing to install and no `PROTOC` to set (an outside `protoc` still works through `PROTOC`).
- There's no `include_file_descriptor_set!`. Read the file `build.rs` wrote with `include_bytes!` (see [`build.rs`](build.rs) and [`pb.rs`](src/pb.rs)):

```rust
// build.rs
grpc_compio_build::configure()
    .file_descriptor_set_path(out_dir.join("echo_descriptor.bin"))
    .compile_protos(&["proto/echo/echo.proto"], &["proto"])?;

// src/pb.rs
grpc_compio::include_proto!("echo");   // was: tonic::include_proto!("echo")
pub const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/echo_descriptor.bin"));
```

The generated code differs from tonic's in three ways that matter when you port a service:

- **The service trait uses `async fn`.** Remove `#[tonic::async_trait]`. The trait has no `Send + Sync + 'static` bound, and its futures don't need to be `Send`.
- **Stream types need not be `Send`.** `type FooStream = Pin<Box<dyn Stream<..> + Send>>` becomes any `'static` stream: `LocalBoxStream<'static, Result<T, Status>>` and `.boxed_local()`, or a concrete type ([`echo.rs`](src/echo.rs) shows both).
- **`use_arc_self(true)` is `use_rc_self(true)`** (`use_arc_self` is its doc alias). Generated methods take `self: Rc<Self>` instead of `self: Arc<Self>`, since handlers run on one slot and need no `Send`. Replace `Arc` with `std::rc::Rc` in the impl, and `FooServer::from_arc(arc)` with `FooServer::from_rc(rc)`.
- **Generated client methods take `&self`,** not `&mut self`. You don't clone a client per call, and several calls can run at once from one client.

## Types

| tonic | grpc-compio |
|---|---|
| `tonic::{Request, Response, Status, Code, Streaming}` | `grpc_compio::{Request, Response, Status, Code}`, `grpc_compio::codec::Streaming` |
| `tonic::metadata::{MetadataMap, MetadataValue, ..}` | `grpc_compio::metadata::{..}`, the same names |
| `tonic::transport::{Channel, Endpoint}` | `grpc_compio::client::{Channel, Endpoint}` |
| `tonic::transport::Server` | `grpc_compio::server::Server` |
| `tonic::transport::{Certificate, Identity, ServerTlsConfig, ClientTlsConfig}` | `grpc_compio::transport::{..}`, the same names |
| `tonic::service::Interceptor` | `grpc_compio::service::Interceptor` on a server, `ClientInterceptor` on a client: another signature, [below](#interceptors) |
| `Request::remote_addr`, `peer_certs`, `extensions` | the same |

`Status` builders (`Status::new`, `invalid_argument`, `with_details`, `with_metadata`) and the `Code` variants match tonic. A unary handler can also set trailers with `Response::set_trailers`. [errors-and-metadata](../errors-and-metadata/SKILL.md) has the details.

## Rich error details

tonic-types becomes grpc-compio-types: `use tonic_types::StatusExt` → `use grpc_compio_types::StatusExt`. `ErrorDetails`, `ErrorDetail`, `RpcStatusExt` and the `pb` types keep their names, and so do the writers: `Status::with_error_details`, `with_error_details_and_metadata`, `with_error_details_vec` and `with_error_details_vec_and_metadata`. The readers drop `get_`, as every getter in grpc-compio does. Each keeps tonic's name as a doc alias, so a docs.rs search for it finds the new name.

| tonic-types | grpc-compio-types |
|---|---|
| `check_error_details()` | `check_error_details()` |
| `get_error_details()` | `error_details()` |
| `check_error_details_vec()` | `check_error_details_vec()` |
| `get_error_details_vec()` | `error_details_vec()` |
| `get_details_retry_info()` | `retry_info()` |
| `get_details_debug_info()` | `debug_info()` |
| `get_details_quota_failure()` | `quota_failure()` |
| `get_details_error_info()` | `error_info()` |
| `get_details_precondition_failure()` | `precondition_failure()` |
| `get_details_bad_request()` | `bad_request()` |
| `get_details_request_info()` | `request_info()` |
| `get_details_resource_info()` | `resource_info()` |
| `get_details_help()` | `help()` |
| `get_details_localized_message()` | `localized_message()` |

Behavior follows gRPC C++. The code and message of the `google.rpc.Status` written into `grpc-status-details-bin` always match the call's status. A status with no details reads as `Ok(ErrorDetails::new())`, not as an error. A detail of a type the crate doesn't know comes back as `ErrorDetail::Unknown(prost_types::Any)` instead of being dropped. [errors-and-metadata](../errors-and-metadata/SKILL.md#rich-error-details) shows both sides.

## Builders

`Endpoint` and `Server` take tonic's methods with tonic's names: `timeout`, `connect_timeout`, `tcp_keepalive`, `tcp_keepalive_interval`, `tcp_keepalive_retries`, `tcp_nodelay`, the `http2_*` keep-alive and window settings, `tls_config`, `user_agent`, `concurrency_limit_per_connection`, `add_service`, `add_optional_service`. Where they differ:

- **The address is a setting:** `Server::listen(addr)`, then `serve()` or `serve_with_shutdown(signal)`. tonic's `serve_with_incoming(stream)` is `Server::listener(Listener::from_incoming(stream))`.

- **`Server::timeout` caps each call's deadline.** A call past it ends `DEADLINE_EXCEEDED`, as a client deadline would. tonic ends the handler with `CANCELLED` ("Timeout expired"). Check clients that match on the code.
- **`Endpoint::origin`** sets `:authority`, as in tonic (only the origin's authority is used).
- **`Channel::balance_list`** and **`Channel::balance_channel`** work as in tonic: `Change` is `grpc_compio::client::Change`, and the sender applies changes at once (`send` or `try_send`), so `capacity` is unused. Names (`dns:`, `unix:`, ...) resolve through `Channel::from_target`.
- **`layer` is `interceptor`,** on the server builder, and on a channel: it takes an `Interceptor`, not a tower layer ([below](#interceptors)).
- **Settings that belong to tower** (`buffer_size`, `executor`, a `ServiceBuilder` over a channel) have no equivalent: there's no worker task to buffer for. Use `channel.interceptor(..)` for the rest.

Defaults follow gRPC C++ where tonic's differ (keep-alive, message limits, connect timeout). [client](../client/SKILL.md) and [server](../server/SKILL.md) list them.

## Routes

tonic's `Routes` and `RoutesBuilder` map one to one to `grpc_compio::server::{Routes, RoutesBuilder}`: `Routes::new(svc)`, `Routes::default()`, `add_service`, and on the builder `&mut add_service` and `routes()`. `Server::builder().add_routes(routes)` (also on `Router`) adds them to a server. A later service with the same name replaces an earlier one, and the routes' fallback, if any, replaces the router's. `Routes` also has `add_optional_service`, `add_service_named` and `fallback`.

```rust
let mut builder = Routes::builder();
builder.add_service(EchoServer::new(EchoService::default()));
if with_health {
    builder.add_service(reporter.service().into_server());
}
Server::builder().listen(addr).add_routes(builder.routes()).serve().await?;
```

What `Routes` doesn't have is the axum side (`into_axum_router`, `prepare`, `into_router`): see [What has no equivalent](#what-has-no-equivalent). [server](../server/SKILL.md#routes-built-apart) has the rest.

## The per-slot, `!Send` model

This changes the most code when you port.

| tonic | grpc-compio |
|---|---|
| a service is `Send + Sync + 'static`; state in `Arc<Mutex<..>>`, atomics | a service lives on one slot; per-slot state in `Cell`/`RefCell` |
| one `Channel` (`Send + Clone`), made in `main` and cloned into every task | a `Channel` is `!Send`: make one per slot, or use a `SlotAwareChannel` |
| `tokio::spawn` needs `Send` futures | `compio::runtime::spawn` (or `grpc_compio::rt::spawn`) runs `!Send` futures on the current slot |
| interceptors are `FnMut` | interceptors are shared by the calls running at once: keep counters in a `Cell` |
| `Box<dyn Error + Send + Sync>` | `Box<dyn Error>` is enough when nothing leaves the slot |

State that every slot shares still goes in an `Arc` (an atomic, a `Mutex`, a cache). Make it once, outside the closure, and clone it in, as [`per_slot.rs`](src/per_slot.rs) does. Anything that is per connection or per call stays local to its slot and needs no lock.

## Serving on every slot

`Router::serve()` serves on the caller's runtime, on one thread. To use several, give `Slots` a closure, which runs on each slot and builds that slot's server. `Slots::serve` returns a handle: `shutdown()` stops it gracefully, and awaiting it waits for every slot. Every slot listens on the same port with `SO_REUSEPORT`, and the kernel spreads connections across them.

```rust
// tonic
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    Server::builder().add_service(EchoServer::new(EchoService::default())).serve(addr).await?;
    Ok(())
}

// grpc-compio
#[compio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    Slots::new("echo", 4)
        .add_server(move |_slot| {
            Server::builder()
                .listen(addr)
                .add_service(EchoServer::new(EchoService::default()))
        })
        .serve()
        .await?;
    Ok(())
}
```

To keep related calls on one slot (a shard, a session), see [slot-routing](../slot-routing/SKILL.md). [server](../server/SKILL.md#serving-on-every-slot) covers shutdown and the handle.

## Interceptors

One API does what tonic's interceptor and a tower stack do together: `Interceptor` on a server, `ClientInterceptor` on a client. It is async, sees the whole call and can wrap the handler. [interceptors-and-observers](../interceptors-and-observers/SKILL.md) covers every hook around a call, and [`interceptors.rs`](src/interceptors.rs) ports a token check, an outcome recorder and a client's token.

### `Interceptor` has tonic's name and another signature

In tonic, an interceptor is a closure from `Request<()>` to `Result<Request<()>, Status>`, the same on both sides. Here it is an async closure that changes what it is given and returns `Ok(())` or the status to refuse the call with. On a server it takes the `Call`; on a client, the call's path and its `Request<()>`. The compiler finds every interceptor to change.

A server's:

```rust
// tonic
fn check(mut request: Request<()>) -> Result<Request<()>, Status> {
    match request.metadata().get("authorization") {
        Some(token) if token == "Bearer alice" => {
            request.extensions_mut().insert(User("alice"));
            Ok(request)
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}
let service = EchoServer::with_interceptor(EchoService::default(), check);

// grpc-compio
async fn check(call: &mut Call) -> Result<(), Status> {
    match call.headers().get("authorization") {
        Some(token) if token == "Bearer alice" => {
            call.extensions_mut().insert(User("alice"));
            Ok(())
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}
let service = EchoServer::with_interceptor(EchoService::default(), check);
```

A client's:

```rust
// tonic
let client = EchoClient::with_interceptor(channel, move |mut request: Request<()>| {
    request.metadata_mut().insert("authorization", token.clone());
    Ok(request)
});

// grpc-compio
let client = EchoClient::with_interceptor(channel, async move |_: &str, request: &mut Request<()>| {
    request.metadata_mut().insert("authorization", token.clone());
    Ok(())
});
```

- **Write the arguments' types** (`call: &mut Call`; `_: &str, request: &mut Request<()>`): the compiler can't infer them.
- **A server's interceptor reads `call.headers()`,** the `http::HeaderMap` itself, not a `MetadataMap`. Text values compare and convert the same way, and `"alice".parse().unwrap()` makes one to insert. For a binary entry, make a `MetadataMap` from a copy: `MetadataMap::from_headers(call.headers().clone()).get_bin("x-sig-bin")`.
- **The method is there:** `call.path()` and `call.authority()` on a server, the closure's first argument on a client. A tonic interceptor that had to become a tower layer to see them can stay a closure.
- **An interceptor is `Fn`, not `FnMut`,** and shared by the calls running at once: keep a counter in a `Cell`.
- **A client that names its type** (`EchoClient<InterceptedService<Channel, AddToken>>`) needs an interceptor with a name, a type that implements `ClientInterceptor`. The shorter way is to give the interceptor to the channel: `EchoClient::new(channel.interceptor(f))` is an `EchoClient<Channel>`.
- **An interceptor used on both sides** in tonic becomes two, one for each trait.

### Instead of a tower stack

grpc-compio isn't built on tower or hyper. A tower `Layer` + `Service` pair, with its `poll_ready` and boxed `Send` future, becomes one type that implements `Interceptor`, with `async fn call(&self, call, next) -> Status`. It can end a call before the handler runs, change headers, run code after the handler, or hook the call's messages and end with `call.hook(..)`; `CallHook::on_end` runs once however the call ends. On the client, `ClientInterceptor` does the same around the opening of the call.

| tonic + tower | grpc-compio |
|---|---|
| `Server::builder().layer(ServiceBuilder::new().layer(a).layer(b))` | `Server::builder().interceptor(a).interceptor(b)` |
| `tonic::service::interceptor(f)`, `InterceptorLayer::new(f)` | nothing to wrap: `Server::builder().interceptor(f)` |
| `XServer::with_interceptor(svc, f)`, `XClient::with_interceptor(ch, f)`, `InterceptedService::new(s, f)` | the same, with an async `f` |
| a `ServiceBuilder` over a `Channel` | `channel.interceptor(i)`, still a `Channel` |
| `tower::limit::ConcurrencyLimitLayer`, `LoadShedLayer` | `concurrency_limit_per_connection`, `load_shed` on the server builder |
| `tower_http::trace::TraceLayer` | the [tracing](../tracing/SKILL.md) spans, built in |

A check of who calls that should run before the server does anything for the call has a place of its own, `Server::authenticate` ([who sends a call](../interceptors-and-observers/SKILL.md#who-sends-a-call-authenticate)).

## Runtime

| tokio | compio / grpc-compio |
|---|---|
| `#[tokio::main]` | `#[compio::main]` (one thread), and `Slots` for more |
| `tokio::spawn` | `compio::runtime::spawn(..).detach()` |
| `tokio::time::{sleep, timeout}` | `compio::time::{sleep, timeout}` |
| `tokio::sync::mpsc` + `ReceiverStream` | `futures_channel::mpsc` (the receiver is a `Stream`) |
| `tokio_stream::iter` | `futures_util::stream::iter` |
| `#[tokio::test]` | `grpc_compio::rt::test(|| async { .. })`, which runs on compio and on compio-sim |

In tests, use `grpc_compio::rt` (`spawn`, `sleep`, `timeout`) so the same test can also run on the simulator. [testing](../testing/SKILL.md) explains seeds and replay, and why in this repository only the sim e2e scenarios do.

## What has no equivalent

- **grpc-web.** Planned as a companion crate ([#85](https://github.com/mattisonchao/grpc-compio/issues/85)).
- **axum and tower glue:** `Routes::into_axum_router`, `prepare` and `into_router`, and serving gRPC and plain HTTP routes from one axum app. grpc-compio isn't built on tower or hyper, and its handlers are `!Send` and per slot. There are two ways to port. Serve the HTTP endpoints (health pages, metrics, REST) on another port with any HTTP server, and keep gRPC on its own port. Or, if the axum app only caught extra gRPC paths (a proxy, a gateway), use `Router::fallback(service)` or `Routes::fallback(service)`: it takes every call no service takes, and `call.path()` says which.
- **`tls-aws-lc`**, the `Send` client (`Channel` across threads) and tower middleware: see above.

What grpc-compio adds that tonic lacks (name resolution, load-balancing policies, service config with retries and hedging, wait-for-ready, call credentials, RBAC, channelz, ORCA, xDS, HTTP/3) is in the [skills index](../README.md).

## See also

- [getting-started](../getting-started/SKILL.md): a first server and client.
- [architecture](../architecture/SKILL.md): slots, the life of a call, and why nothing is `Send`.
- [compatibility](../reference/compatibility.md): the interop matrix, including tonic.
