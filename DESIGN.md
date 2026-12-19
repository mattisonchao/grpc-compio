# grpc-compio design

Status: draft for review. No framework code is written until this is approved.

## 1. Goal

grpc-compio is a gRPC framework for the [compio] runtime (thread-per-core, io_uring on Linux, kqueue on macOS). It is built on [`h2`] used directly, and its API follows [tonic]'s.

Who it's for: anyone writing gRPC services or clients on compio, especially thread-per-core programs that keep `!Send` state on each core (storage engines, proxies, databases). It is a general-purpose framework, published on crates.io. Its defaults are chosen for general use, not for any one application.

Where it comes from: Oxia's Rust data server runs on compio and carries about 3.6k lines of its own gRPC code on h2. Much of the transport here is taken from that code, now made generic. Oxia is expected to be an early user, but it gets no special treatment in the API or the defaults.

Why not tonic:

- tonic is built on tokio, hyper and tower, and every handler, body and codec must be `Send`. On compio, handlers own per-core state (`Rc`, `RefCell`) and must not move between threads.
- tonic's hyper server can't hold a stream back without problems. If a router stops reading a stream (for example, while a shard is not ready yet), hyper either keeps buffering or the connection's flow-control window fills and every stream on the connection stalls. Oxia hit this and moved to h2 directly. We need control over when HTTP/2 window capacity is released.
- There is no gRPC library for compio. gmf targets monoio/glommio and is server-only.

Non-goals for now: running on tokio or any other runtime, adapters that host tonic services or serve tonic clients, a tower compatibility layer and gRPC-Web. HTTP/2 (h2) comes first. HTTP/3 over QUIC follows in 0.2 as an experimental feature, behind the transport boundary (section 5). grpc-compio is built for compio's model (one runtime per core, one thread per core) and its API follows that model. It keeps tonic's names so it is familiar, not so it can mix with tonic. (The long-term feature scope is in FEATURES.md.)

## 2. Principles

1. **Similar to tonic, changed where our model needs it.** `Request`, `Response`, `Status`, `Code`, `MetadataMap`, `Streaming`, the `Codec` trait, generated `FooServer<T>` and `FooClient`, and `Server::builder()` keep their tonic names and shapes, so the API is familiar. tonic is the starting point, not a contract: where the per-core model, `!Send` handlers or correctness call for a different API, we change it. Each difference is listed with its reason in API.md ("Differences from tonic"), and a new one is added to that list in the PR that makes it.
2. **No `Send`, no tower.** Handlers are plain `async fn` in traits. They run on the core that accepted the connection. Nothing requires `Send` unless the user hands a call to another core (section 9).
3. **One connection lives on one core.** Each core accepts its own connections (`SO_REUSEPORT`), drives its own h2 connections and runs its own handlers. There are no cross-core locks on the request path.
4. **Flow control is explicit.** HTTP/2 window capacity is released only when the application takes a message. A handler or router that stops reading holds back that one stream, not the connection.
5. **Stable Rust, small dependencies.** h2, http, bytes, compio, and prost behind a feature. No tokio runtime: we only use tokio's `AsyncRead`/`AsyncWrite` traits, because h2 needs them.

## 3. Workspace layout

```
grpc-compio/
  Cargo.toml              # workspace
  grpc-compio/            # core library
  grpc-compio-build/      # codegen from .proto (like tonic-build)
  grpc-compio-health/     # grpc.health.v1 service (0.2)
  grpc-compio-sim/        # deterministic simulator for tests (section 12a), not published
  examples/               # helloworld, routeguide, streaming, tls
  interop/                # grpc-go interop client + server binaries
  tests/                  # cross-crate integration tests
```

Features of the `grpc-compio` crate:

- `http2` (default): the h2 transport.
- `http3` (experimental, 0.2): HTTP/3 over QUIC through `compio-quic`.
- `server` (default): `Server`, `Router`, listener.
- `client` (default): `Channel`, `Endpoint`.
- `prost` (default): `ProstCodec`.
- `tls`: rustls through compio-tls (ring provider), ALPN `h2`.
- `codegen`: re-exports that generated code needs.
- `gzip` / `zstd`: compression (later, section 11).

Toolchain: stable Rust. MSRV 1.88, the same as tonic 0.14, whose code we fork (edition 2024, which compio also uses). CI runs on Linux and macOS: fmt, clippy `-D warnings`, doc `-D warnings`, tests, MSRV build, and interop on Linux.

## 4. Mapping from tonic

Each tonic piece, and what it becomes here.

**`tonic::Status`, `Code`** → same API. It has a `code`, a `message`, `details: Bytes` (serialized `google.rpc.Status`, sent as `grpc-status-details-bin`) and `metadata`. The constructors (`Status::not_found(..)`, `Status::with_details(..)`) and `Code` values are the same as tonic's. Mapping HTTP status to `Code` follows the gRPC spec ([`http-grpc-status-mapping.md`]). Messages are percent-encoded on the wire. This is adapted from tonic (MIT) and Oxia's `grpc.rs`.

**`MetadataMap`, `MetadataKey`, `MetadataValue<Ascii|Binary>`** → same API, a wrapper over `http::HeaderMap`. `-bin` keys are base64-encoded on the wire. Reserved headers (`grpc-*`, `content-type`, `te`, `:pseudo`) are filtered in both directions, as tonic does.

**`Request<T>`, `Response<T>`** → same API (`metadata()`, `get_ref()`, `into_inner()`, `extensions()`, `set_timeout()`). Additions: `Request::deadline() -> Option<Instant>` on the server side, and `Request::remote_addr()`.

**`codec::{Codec, Encoder, Decoder, EncodeBuf, DecodeBuf}`** → same names and methods, without the `Send` bounds:

```rust
pub trait Codec {
    type Encode: 'static;
    type Decode: 'static;
    type Encoder: Encoder<Item = Self::Encode, Error = Status> + 'static;
    type Decoder: Decoder<Item = Self::Decode, Error = Status> + 'static;
    fn encoder(&mut self) -> Self::Encoder;
    fn decoder(&mut self) -> Self::Decoder;
}
pub trait Encoder {
    type Item; type Error: From<std::io::Error>;
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error>;
}
pub trait Decoder {
    type Item; type Error: From<std::io::Error>;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error>;
}
```

`ProstCodec` is the default (feature `prost`). Other codecs plug in the same way. For example, a user of buffa adds a small `BuffaCodec` in their own crate. The build crate takes the codec path as an option (`.codec_path("my::BuffaCodec")`), as tonic-build does.

Framing is the gRPC 5-byte prefix (flag + u32 length). The deframer is zero-copy when a message fits in one received chunk and copies only when a message spans chunks (taken from Oxia's `MessageDeframer`). Size limits: `max_decoding_message_size` (default 4 MiB, as tonic) and `max_encoding_message_size`.

**`Streaming<T>`** → same `message().await` and `trailers().await`, and it implements `futures_core::Stream`. Flow-control behaviour is new (section 7).

**`server::Grpc`, `UnaryService`, `ServerStreamingService`, …** → an internal `server::Grpc<C>` with `unary`, `server_streaming`, `client_streaming` and `streaming` methods, as in tonic. Generated code calls these. They are public so generated code can call them, and documented as codegen API, as in tonic.

**Generated service trait** → the same shape as tonic, but with native `async fn` and no `Send`:

```rust
pub trait Greeter: 'static {
    async fn say_hello(&self, request: Request<HelloRequest>)
        -> Result<Response<HelloReply>, Status>;

    type ListFeaturesStream: Stream<Item = Result<Feature, Status>> + 'static;
    async fn list_features(&self, request: Request<Rectangle>)
        -> Result<Response<Self::ListFeaturesStream>, Status>;

    async fn record_route(&self, request: Request<Streaming<Point>>)
        -> Result<Response<RouteSummary>, Status>;
}
```

The generated `GreeterServer<T>` holds an `Rc<T>` and implements our internal `Service` and `NamedService` traits. `GreeterServer::with_interceptor(svc, f)` and the `max_*_message_size` / compression setters are the same as tonic's.

**`transport::Server`** → `Server::builder()` with the same setters where they apply (`http2_keepalive_interval`, `http2_keepalive_timeout`, `initial_stream_window_size`, `initial_connection_window_size`, `max_concurrent_streams`, `max_frame_size`, `timeout`, `tcp_nodelay`, `tls_config`) and `add_service(..)`. The serve entry points differ because of thread-per-core (section 6).

**`transport::Channel`, `Endpoint`** → the same builder (`Endpoint::from_static("http://..")`, `connect_timeout`, `timeout`, `keep_alive_while_idle`, `http2_keep_alive_interval`, `keep_alive_timeout`, `tls_config`, `connect()` / `connect_lazy()`). `Channel` is `Clone` (an `Rc`) and `!Send`, and it belongs to one core.

**Generated `GreeterClient<T>`** → same methods. tonic takes `&mut self` because tower needs `poll_ready`. We take `&self`, which accepts every call site tonic accepts. `GreeterClient::with_interceptor(channel, f)` is the same.

**`service::Interceptor`** → the same signature, `FnMut(Request<()>) -> Result<Request<()>, Status>`, so existing interceptors work unchanged. A wider hook for things a sync interceptor can't do (async auth, per-call metrics) is in section 10.

**`tonic-build`** → `grpc-compio-build`, with the same builder (`configure().build_server().build_client().compile_protos(..)`). It uses `prost-build`'s `ServiceGenerator`, as tonic-build does, so message types still come from prost. A generic mode emits only service code from a service description, which lets other codecs (buffa) reuse it.

**tonic-health, tonic-reflection** → `grpc-compio-health` and reflection, both in 0.2 (FEATURES.md).

**`transport` with tower layers, `Router::layer`, `Routes`** → not provided. Section 10 replaces them.

## 5. Transport and I/O

```
compio TcpStream ──(compio-io `compat`)──► futures-io AsyncRead/Write
        │                                          │
  compio-tls (rustls)                     thin shim to tokio::io traits
                                                   │
                                                  h2 (server or client)
```

- h2 needs tokio's `AsyncRead`/`AsyncWrite`. We depend on `tokio` with default features off (only the I/O traits, no runtime). The shim is Oxia's `TcpIo`/`TlsIo`: reads use `poll_fill_buf`/`consume` over compio's owned buffers.
- `TCP_NODELAY` is always on. Without it, small gRPC frames see about 40 ms Nagle delays.
- TCP keep-alive: 15 s idle, 15 s interval, 9 probes (server and client, configurable).
- TLS: rustls 0.23 through compio-tls, ALPN `h2` required, handshake timeout (default 10 s, configurable). h2c (cleartext with prior knowledge) is supported. The HTTP/1.1 Upgrade path is not.
- Unix domain sockets: later, behind the same `Listener`/`Connector` traits.

h2 is driven by a task on the connection's core (`compio::runtime::spawn(..).detach()`). A dropped compio `JoinHandle` cancels its task, so every long-lived task is detached and stopped through explicit shutdown signals.

### Transport boundary

HTTP/2 (h2) is the first transport, not the only one. An in-process transport comes in 0.2, and a UDP-based one (QUIC with HTTP/3, through `compio-quic`) may come later. So everything that touches h2 lives behind one crate-private call-transport interface, under `transport/http2/`:

- **Connection:** accept or dial; graceful shutdown (HTTP/2 GOAWAY; QUIC application close after draining); a liveness check (HTTP/2 PING; QUIC PING and idle timeout); the peer's address and TLS identity.
- **Stream:** open or accept with request headers; send data and trailers; receive data; release flow-control credit; reset with a gRPC-mapped code (HTTP/2 RST_STREAM; QUIC RESET_STREAM and STOP_SENDING); notice a reset from the peer.

Above this line, the code doesn't know which transport it runs on: `Streaming`, `server::Grpc` and `client::Grpc`, deadlines, cancellation, interceptors, routing, load balancing and core routing. The rules that matter carry over:

- the flow-control rule (section 7): QUIC also has per-stream and per-connection credit,
- cancellation and deadlines: they map to stream resets on both,
- core routing (section 9): only the way a connection reaches a core differs. With QUIC, a core can be chosen through the connection ID.

The interface stays crate-private until a second network transport exists, so its shape can still change. gRPC over HTTP/3 is specified by gRFC G2 ("gRPC over HTTP/3", status Implemented), but only grpc-dotnet implements it so far. So it ships in 0.2 behind an experimental `http3` feature (on `compio-quic` with its `h3` support). It keeps the gRPC format: the same headers, 5-byte-prefixed messages and trailers, carried by HTTP/3 instead of HTTP/2. Servers keep serving h2 for every other client.

**Choosing transports.** h2 and HTTP/3 plug in under the boundary, and users choose between them:

- Cargo features: `http2` (default) and `http3` (experimental, adds `compio-quic`). A build without a feature compiles none of its code or dependencies.
- Server: `Server::builder().http2(true).http3(true)` serves either or both on the same port number.
- Client: HTTP/2 by default. `Endpoint::http3(true)` forces HTTP/3. Otherwise the client finds HTTP/3 through `alt-svc` and falls back to h2 (below).

**Third-party transports, later.** The boundary becomes a public trait only once three transports use it (h2, HTTP/3, in-process), so its shape comes from real needs and doesn't just copy h2. It is then published behind an `unstable-transport` feature, and stabilized when it stops changing (0.3 or later). Until then it stays crate-private. gRPC C++ also keeps its transports internal, and grpc-rust's `grpc` crate marks its transport trait unstable.

### HTTP/3 between grpc-compio peers (0.2, experimental)

Among other gRPC implementations only grpc-dotnet speaks gRPC over HTTP/3 (G2). grpc-go, grpc-java (except through Cronet on Android) and gRPC C++ do not. So the first users are our own client and server. That covers a Rust client talking to a grpc-compio server, and grpc-compio servers talking to each other (for example, replication).

- **One server, both transports.** A server can listen on TCP (h2) and on UDP (HTTP/3) on the same port number (milestone 15). HTTP/3 always needs a TLS config, even when h2 runs in plain text. The same services and the same per-core model serve both. Go, Java, C++ and tonic clients keep using h2 with no change.
- **How a client finds out:**
  - explicitly, with `Endpoint::http3(true)`, when the server is known to support it,
  - automatically: the server adds `alt-svc: h3=":<port>"` to its h2 responses, the standard way HTTP advertises HTTP/3. The client caches it per server (for the `ma` lifetime it gives) and moves new calls to HTTP/3.
- **Fallback:** if UDP is blocked or the QUIC handshake fails, the client keeps using h2 and tries HTTP/3 again later with backoff. A call never fails just because QUIC is unavailable. Calls that are already running stay on their connection.
- **Per core:** each core runs its own QUIC endpoint on the shared UDP port (reuse-port), and later core routing can steer by QUIC connection ID.
- **Tested** with our client against our server across the whole in-process and deterministic suites, plus a fallback test with UDP blocked. grpc-dotnet joins the interop matrix for HTTP/3 (it implements G2), and others are added when they support it.

## 6. Server

### Thread-per-core

Handlers are `!Send`, so a service can't be built once and shared. Each core builds its own services. There are two layers:

1. **Per core (the core API).** On a compio runtime thread:

   ```rust
   let listener = Listener::bind(addr, ListenerOptions::reuse_port()).await?;
   Server::builder()
       .add_service(GreeterServer::new(MyGreeter::new(shard_state)))
       .serve_with_listener(listener, shutdown_signal)
       .await?;
   ```

   `Server::builder().add_service(..).serve(addr)` also works, for a single core, as in tonic.

2. **Multi-core helper.** It starts N threads, each with a compio runtime, and calls a factory on each:

   ```rust
   grpc_compio::server::run_per_core(cores, addr, |core| {
       Server::builder().add_service(GreeterServer::new(MyGreeter::new(core)))
   })?;
   ```

   The factory is `Fn(CoreId) -> ServerBuilder + Send + Sync`. Only the factory crosses threads, never the services. Programs that manage their own threads use layer 1.

`Listener::bind` with `reuse_port` binds the first socket normally and sets `SO_REUSEPORT` on it and on the later ones. A real port conflict still fails on the first bind. The kernel spreads connections across cores. On macOS, `SO_REUSEPORT` doesn't load-balance, so the docs recommend one accepting core there. Accept errors back off from 5 ms up to 1 s instead of spinning.

Other listener modes:

- `ListenerOptions::port_per_core(base_port)`: core `i` also listens on `base_port + i`, so a client can connect straight to one core (used by client-side direct routing, section 9).
- `ListenerOptions::configure(|socket| ..)`: a hook that gets the socket2 socket before `bind`, to set any option (for example `SO_INCOMING_CPU` or a reuseport BPF program on Linux).
- `Listener::from_std(..)`: wrap a socket the application built itself.

### Routing

`Router` maps `/package.Service/` to a service through a hash map of `NamedService::NAME`, as tonic's `Routes` does. An unknown service or method returns `Unimplemented` in a Trailers-Only response.

### Request head checks

In grpc-go's order: method must be `POST` (405), `content-type` must start with `application/grpc` (415), `te: trailers`, `grpc-timeout` syntax, and `grpc-encoding` must be supported (else `Unimplemented`, with `grpc-accept-encoding`).

### Per-call life cycle

1. h2 yields `(http::Request<RecvStream>, SendResponse)`.
2. The head is checked, the route found, and the call spawned as a detached task on the same core.
3. The deadline from `grpc-timeout` starts a timer. When it fires, the handler future is dropped, the response becomes `DeadlineExceeded` (or, if headers were already sent, trailers with `DeadlineExceeded`), and the stream is reset with `CANCEL`.
4. If the client resets the stream, the handler future is dropped (tonic does the same). This is detected through `SendResponse::poll_reset`.
5. Responses: headers, then data frames, then trailers (`grpc-status`, `grpc-message`, `grpc-status-details-bin`, custom trailers). If there are no messages, a single Trailers-Only HEADERS frame is sent.

### Keep-alive rules for clients

As in grpc-go's server keep-alive settings, all configurable on `Server::builder()`:

- `http2_keepalive_interval` / `http2_keepalive_timeout`: the server pings idle clients and closes the connection if they don't answer.
- Not possible yet: grpc-go's minimum ping interval for clients (`too_many_pings`). h2 answers incoming PINGs itself and doesn't tell the application about them, so this needs a change in h2 first (an upstream issue or PR).
- `max_connection_idle`, `max_connection_age` and `max_connection_age_grace` (all off by default). When one is reached, the server sends GOAWAY and closes the connection gracefully, so load balancers get a chance to rebalance.

### Graceful shutdown

The shutdown future triggers h2 `graceful_shutdown` (GOAWAY) on every connection on that core and stops accepting. `serve_with_listener` returns once in-flight calls finish or a drain timeout passes. Each core's shutdown is independent.

## 7. Flow control (the D44 problem)

**The problem.** h2 gives each stream and the connection a receive window. Capacity comes back only when the application calls `FlowControl::release_capacity`. With hyper or tonic, the server reads bodies eagerly, so it can't apply backpressure per stream without also stalling the connection. Since h2 0.4.16, data frames that are received but not read also count toward a limit, and h2 answers with `ENHANCE_YOUR_CALM` and closes the connection. So "just don't read" doesn't work either.

**The rule (taken from Oxia).** `Streaming` always reads frames out of h2 into its own deframer, so h2 never holds unread frames. It releases window capacity in two cases:

- when a message is handed to the application (`message().await` returns it), the bytes of that message are released, and
- while the application waits for a message that hasn't fully arrived, the bytes of that partial message are released, so a message bigger than the window can still arrive.

What this does: a handler (or router) that stops calling `message()` lets at most one stream window of data pile up for that stream. Then the client stops sending on that stream. Other streams on the connection keep flowing, as long as the connection window is bigger than the sum of held stream windows.

**Window defaults.** Equal stream and connection windows are a bad fit for this rule. h2's default is 65,535 bytes for both, and tonic (through hyper) uses 1 MiB for both. Either way one held stream can use up the whole connection window and stall every other stream. The defaults are chosen for general use:

- stream window: 1 MiB, the same as tonic, so single-stream throughput matches what tonic users expect,
- connection window: 16 MiB, so about 15 streams can be held at full window before the connection stalls. This is also the most a peer can make one connection buffer, which bounds memory. grpc-go's adaptive window grows up to the same 16 MiB,
- both configurable on `Server::builder()` and `Endpoint`. Adaptive (BDP-based) window sizing, as in grpc-go, is a later option.

**API.** Nothing new is needed for the basic case: not reading means backpressure. For routers and diagnostics, `Streaming` adds:

- `Streaming::buffered_bytes()`: bytes received and not yet released,
- `Streaming::is_end_stream()`.

The same rule applies to the client side of streaming calls.

## 8. Client

- `Endpoint` → `Channel`. One `Channel` holds at most one HTTP/2 connection to one address. It dials lazily, shares one in-flight dial between concurrent callers, and redials after the connection ends (with backoff: 1 s base, ×1.6, jitter 0.2, 120 s max, as gRPC's connection backoff spec).
- The h2 connection is driven by a detached task on the channel's core.
- Keep-alive: an HTTP/2 PING after `http2_keep_alive_interval` (default off, as tonic) with `keep_alive_timeout` (default 20 s). A missed ping closes the connection, failing in-flight calls with `Unavailable`.
- Deadlines: `Request::set_timeout` or `Endpoint::timeout` sends `grpc-timeout` and arms a local timer. When it fires, the call fails with `DeadlineExceeded` and the stream is reset with `CANCEL`.
- Cancellation: dropping a call future or a response `Streaming` resets the stream with `CANCEL`.
- Streaming calls: client streaming and bidi take any `Stream<Item = T>` as input, as in tonic. Output is a `Streaming<T>`.
- Wait-for-ready: by default a call fails at once with `Unavailable` while the channel can't connect, as gRPC specifies. With `Request::wait_for_ready(true)` it waits for a connection until its deadline instead.
- Per-core pooling (one `Channel` per target per core) is left to the application. A small `ChannelPool` helper may come later.
- A `Channel` is `!Send`. To call from several cores, make one channel per core.

## 8a. Name resolution and load balancing

gRPC connections live a long time, so an L4 load balancer spreads connections, not calls. Without an L7 proxy in front, the client must balance. tonic has `Channel::balance_list` and `balance_channel`, and users expect the same.

- **`Resolver` trait:** produces a list of addresses and updates to it. Built in: a static list, and DNS (re-resolved every 30 s and after a connection fails). Applications can plug in their own (Kubernetes, Consul).
- **Policies:**
  - `pick_first`, gRPC's default: one connection, failing over to the next address,
  - `round_robin`: one connection per address, calls spread across the ready ones.

  A `Picker` trait allows custom policies later.
- **API:** `Channel::balance_list(endpoints)` as in tonic, and `Endpoint::resolver(..)` with `.load_balancing(Policy::RoundRobin)`.
- **Thread-per-core:** each core's balanced channel owns its own sub-connections and picker, with no locks on the call path. The resolver's address list is shared across cores (an `Arc`, swapped as a whole) and each core reacts to updates on its own.
- **With core routing (0.2):** load balancing picks the server, and core routing then picks the core on it.

Not included: xDS, RLS, weighted and outlier-detection policies, service-config-driven policies.

## 9. Core routing

### Problem

Thread-per-core apps own data per core. A sharded store, for example, keeps each shard's state on one core, with no locks. But a connection lands on whichever core the kernel picks, so a call for shard 5 often arrives on a core that doesn't own shard 5. Shards also move between servers, so a fixed "shard → port" map doesn't work.

### Idea

The framework knows the total number of compio threads, N. Each call carries a **route key**, a `u64` such as a shard id. The core that owns a key is a pure function of the key and N:

```
core = placement(key, N)
```

The application uses the same function to decide where it keeps each shard's state. The router uses it to send each call to that core. Both sides compute it, so no table needs to be shared or kept in sync.

### Placement

`Placement` is a small public type. The application and the router both call `placement.core_of(key)`. There are two built-in kinds, and an application can supply its own (see "Custom placement" below):

- **Hash (the default).** `core = jump_hash(mix64(key), N)`.
  - `mix64` is the splitmix64 finalizer, so sequential ids (shard 0, 1, 2, …) still spread evenly.
  - `jump_hash` is Lamping and Veach's jump consistent hash. If N changes between restarts, only about 1/N of keys move to a new core.
  - Both are about ten lines, fully specified, and stable across releases. Clients written in other languages can compute the same result.
- **Buckets.** `bucket = mix64(key) % B` (B fixed, for example 1024, and at least N), then `core = table[bucket]`. The table starts as `bucket % N`. The application can reassign a bucket to another core at runtime, to move load off a hot core. The table is shared by all cores (`Arc`, swapped as a whole) and carries a version number.

**Custom placement.** `Placement` is a trait with `fn core_of(&self, key: u64) -> Option<CoreId>`, and hash and buckets are its two built-in implementations. An application that places by its own rule (for example, the core with the fewest shards) implements it over its own table, and the router uses that table. `None` means "no owner known here", and the call runs on the accepting core. Clients can't compute a custom placement, so they need the core from the application (for example, in its shard assignments).

**Hash and load.** A hash spreads keys evenly only when there are many keys per core. With few (8 shards on 8 cores), some cores usually get two or three and others none. Applications with few keys per core should use buckets or a custom placement.

### Server-side redirect (the default)

```rust
let group = CoreGroup::new(n_cores);                  // N threads, one inbox per core
let placement = Placement::hash(group.len());

Server::builder()
    .core_group(&group, core_id)
    .route_by(placement.clone(), |method, metadata| {
        // Return the route key, or None to run on the accepting core.
        metadata.get("shard-id")?.to_str().ok()?.parse().ok()
    })
    .add_service(...)
```

For each new call, on the accepting core:

1. The router calls the key function with the method path and request metadata. The key must be in the headers, because the body isn't decoded yet.
2. The router computes `core_of(key)` again, whatever the client did. If there is no key, or the owner is this core, the call runs here with no hop. That is the normal case when the client chose the core correctly. The check is one hash (or one table read) per call.
3. Otherwise, which happens only for an old, stale or unaware client, the raw call is handed to the owner core's inbox. The raw call is `http::Request<RecvStream>` plus the response handle; h2 makes both `Send` (it uses `Arc<Mutex>` inside). The owner core decodes the call and runs the `!Send` handler there, with plain `Rc` access to the shard.

With a custom placement, the accepting core's view can be behind (the key just moved). If the target core doesn't own the key, it returns the call before reading any of its body, and the accepting core looks up the owner again. Since no body was read, nothing is lost.

Deadlines, cancellation and flow control work the same as for a local call. `Streaming` on the owner core releases window capacity through the same h2 handle.

What it costs: the h2 connection stays on the accepting core, so each frame of a moved call passes through that core, which is one cross-core hop. The decoding and handler work all happen on the owner core.

### Client-side direct routing

This removes the hop:

- Each core also listens on its own port (`base_port + core`, the `ListenerOptions::port_per_core` mode in section 6).
- A built-in `grpc_compio.v1.Placement` service reports N, the per-core ports, the placement kind and, for buckets, the table and its version.
- A `CoreAwareChannel` on the client fetches this, computes `core_of(key)` for each call, and sends the call on its connection to that core's port. The call is accepted on the owner core with no hop.

The client can only be wrong in one way: it holds a stale placement (N changed, or a bucket moved). In that case the server still redirects the call (it is always correct), adds a `grpc-compio-placement-version` response header, and the client refetches. Fast when the client is up to date, correct when it isn't.

### When shards move

- **Between servers.** Nothing extra is needed. The new server computes the same `core_of(shard)` for its own N, the application loads the shard on that core, and calls get routed there. The client only has to learn the shard's new server, which the application already handles.
- **Between cores on one server (bucket mode only).** The application first moves the shard's state to the new core, then reassigns the bucket. Calls that start afterwards go to the new core. Streams that are already running stay on the old core. The application ends them (for example with `Unavailable`) and clients reopen them, which then lands on the new core.
- **N changes.** This takes a restart. With jump hash, only about 1/N of keys move.

### Split between framework and application

The framework provides `CoreGroup` (N and the per-core inboxes), `Placement` (hash and buckets), `route_by`, the call redirect, the `Placement` service, the per-core ports and `CoreAwareChannel`.

The application provides the route key (which metadata header holds it), places its state with `core_of`, and handles moving shards and bucket reassignment.

Both ship in 0.2: server-side redirect first, then client-side direct routing.

## 10. Interceptors, middleware, metrics

- `Interceptor` is async (`async fn call(&self, Request<()>) -> Result<Request<()>, Status>`) and is used the same way as tonic's (`FooServer::with_interceptor`, `FooClient::with_interceptor`, `InterceptedService`). tonic-style sync closures still work through a blanket impl. See API.md.
- tower layers are not supported. In their place, a small server-side `CallObserver` trait (milestone 8) sees each call's start (method, metadata, peer) and end (code, latency, message counts). That is enough to build go-grpc-prometheus-style or OpenTelemetry metrics and tracing outside the library, without it depending on any metrics crate.

## 11. Compression

Not in the first milestones. Until then, the server advertises `grpc-accept-encoding: identity`, answers a request with an unknown `grpc-encoding` with `Unimplemented`, and treats a frame with the compressed flag but no `grpc-encoding` as `Internal`, per the spec. gzip and zstd come later behind features, with tonic's `send_compressed`/`accept_compressed` API.

## 12. Conformance and testing

Every feature is verified against the official implementations, not only our own tests. gRPC C++ is the reference (FEATURES.md), with grpc-go and grpc-rust/tonic alongside.

### Our own tests

- **Unit tests** per module. The tests that come with forked tonic code are kept.
- **In-process tests**: our client against our server, for all four call types, deadlines, cancellation, flow control (a held stream doesn't block another stream on the same connection) and graceful shutdown.
- **Deterministic runs** of the same tests under many seeds (section 12a).

### Cross-implementation interop matrix

For each case in gRPC's interop spec ([`interop-test-descriptions.md`]), both directions are run against each implementation:

- **C++** (`grpc/grpc` `test/cpp/interop`): `interop_client` and `interop_server`,
- **Go** (`grpc/grpc-go` `interop`): client and server,
- **Rust** (`grpc/grpc-rust` `interop`): the tonic and grpc-crate clients and servers.

That is our client against their three servers, and their three clients against our server. All of them run on every PR, at pinned versions.

Cases, by the phase whose feature they test:

- **0.1:** `empty_unary`, `cacheable_unary`, `large_unary`, `client_streaming`, `server_streaming`, `ping_pong`, `empty_stream`, `custom_metadata`, `status_code_and_message`, `special_status_message`, `unimplemented_method`, `unimplemented_service`, `cancel_after_begin`, `cancel_after_first_response`, `timeout_on_sleeping_server`, `rpc_soak`, `channel_soak`, `max_concurrent_streams_connection_scaling`, `per_rpc_creds` (bearer through an interceptor).
- **0.2:** `client_compressed_unary`, `server_compressed_unary`, `client_compressed_streaming`, `server_compressed_streaming`.
- **0.4:** `orca_per_rpc`, `orca_oob`.
- **0.7** (separate job, needs Google Cloud credentials): `compute_engine_creds`, `jwt_token_creds`, `oauth2_auth_token`, `google_default_credentials`, `compute_engine_channel_credentials`.

### Special C++ harnesses

C++ has extra test programs beyond the interop cases. We run them where they apply:

- **`http2_client`** (0.1): HTTP/2 edge cases against our server (RST_STREAM after headers or data, GOAWAY, PING, max streams).
- **`reconnect_interop_client` / `reconnect_interop_server`** (0.1): reconnect backoff timing, against our client.
- **`stress_interop_client`** (0.1): a mix of interop cases under load, against our server, with `metrics_client`.
- **`pre_stop_hook_server`** (0.1): graceful shutdown behaviour.
- **`observability_client`** and the OpenTelemetry helpers (0.4): metric and log names.
- **`xds_interop_client` / `xds_interop_server`** and xDS federation (0.6): through gRPC's PSM interop framework (`grpc/psm-interop`). It needs a Kubernetes cluster and an xDS control plane, so it runs in its own nightly job.
- **`istio_echo_server`** (0.6): service-mesh behaviour.

### Ported test cases

Code can't be shared across languages, but test cases can:

- **From grpc-rust and tonic (Rust, MIT):** the tests for status, metadata, codec, LB policies, resolvers, service config and retry are ported with the code they test. Each keeps a note of its source file and version, and the MIT notice in `THIRD-PARTY.md`.
- **From C++ core and grpc-go:** table-driven cases are ported as data, for example service-config and retry-policy JSON parsing, LB config parsing, `grpc-timeout` parsing, percent-encoding, HTTP-to-gRPC status mapping, backoff values and keep-alive rules. Each table names the upstream test it came from.

### Tests for what only we do

The interop suites prove that we speak gRPC. They can't test our own guarantees, because no other implementation has them. These get their own tests, and each one runs on real compio and under the deterministic runtime:

- **`!Send` handlers.** Compile tests (`trybuild`):
  - a service holding `Rc<RefCell<..>>` state compiles and serves,
  - generated traits, streams, interceptors and observers need no `Send`,
  - the API does demand `Send` where a value really crosses threads (the `run_per_core` factory).
- **Calls stay on their core.** Each handler records its thread, and the test asserts it equals the thread that accepted the connection: for unary calls, streams, interceptors and observer callbacks. The client side is checked the same way for `Channel` tasks.
- **Per-core accept (Linux).** With N cores on one port, connections spread across all cores, and a port already in use still fails at bind. Shutting down one core leaves the others serving. (macOS: one accepting core, as documented.)
- **Flow control (section 7):**
  - a stream that stops reading doesn't block other streams on the same connection,
  - the memory it holds stays at most one stream window,
  - many small frames on a held stream don't trigger h2's `ENHANCE_YOUR_CALM`,
  - a message larger than the window still arrives while the handler waits for it,
  - with more held streams than the connection window covers, the connection stalls as documented, and recovers when the streams are read,
  - the same checks on the client side.
- **Cancellation drops work.** When the client resets or the deadline fires, the handler future is dropped (a drop guard in the handler records it), and no task is left running. The library never drops a compio `JoinHandle` by accident: a test counts live tasks before and after.
- **Runtime shutdown.** Stopping a core with calls in flight ends them with `Unavailable` and frees everything. No panics from timers or tasks running after their runtime has gone.
- **compio backends.** CI runs the suite on both of compio's Linux drivers (io_uring, and the polling fallback), and on macOS (kqueue).
- **Core routing (0.2):**
  - a call that lands on the right core runs there with no hop (thread check),
  - a wrong-core call is redirected, and deadline, cancellation and flow control still work across the hop,
  - a stale client placement is corrected,
  - a custom placement bounces a call whose owner moved, without losing its body,
  - golden vectors: a fixed table of `key → core` for N = 1…64, checked in as a file, so the hash never changes by accident and clients in other languages can test against the same file.
- **A sample sharded service** (an example that also runs as a test): shards owned per core, clients picking the core, shards moving between servers. It's the end-to-end check that the pieces fit as section 9 describes.
- **Performance guards.** The benchmarks track p50 and p99 latency and throughput per release. A PR that worsens them past a set threshold fails the nightly job.

### Protocol and performance

- **h2spec**: HTTP/2 conformance of our server (0.1).
- **Benchmarks**: gRPC's benchmark scenarios (the C++ `qps_worker` driver), comparing us with C++, Go and tonic (basic in 0.1, full in 0.4).

### How it runs in CI

- Per PR (Linux): the 0.1 interop matrix against Go and Rust, h2spec, and the deterministic seeds.
- C++ interop: building gRPC C++ with Bazel takes a long time, so its binaries are built once per pinned version and cached (as a container image in the repository's registry). The C++ matrix runs per PR from that cache.
- Nightly: the soak and stress cases, 10,000 deterministic seeds, the xDS/PSM job (from 0.6) and the Google Cloud credential job (from 0.7).
- A feature counts as done only when its interop cases pass against C++, Go and Rust in both directions.

## 12a. Deterministic runtime for our tests

Races between deadlines, cancellation, reconnects, keep-alive and flow control are the bugs that hurt gRPC libraries most, and they are flaky to catch with real sockets and real time. So our own tests can also run on a deterministic runtime. It is internal: not published, not part of the API, never in a user's build.

**How it is switched in.** Library code reaches the runtime only through one internal module, `rt`: `spawn`, `sleep`, `timeout`, `now`, `TcpListener`, `TcpStream`, DNS lookup. It is switched at compile time, as madsim does for tokio:

- normal builds: `rt` re-exports compio, so there's no trait and no cost,
- `RUSTFLAGS="--cfg grpc_compio_sim"`: `rt` re-exports the deterministic runtime from the workspace crate `grpc-compio-sim` (`publish = false`).

h2 needs no change, because it only reads and writes bytes and has no timers.

**What the deterministic runtime does:**

- **Scheduling.** One thread. The next ready task is chosen by a seeded random generator, so each seed is one specific interleaving. The simulated "cores" of a multi-core test all run on it, so cross-core paths are covered too.
- **Time.** Virtual: it jumps to the next timer when no task is ready. A 30 s keep-alive test takes milliseconds.
- **Network.** In-memory connections between simulated hosts and ports. Faults are chosen by the seed:
  - latency, slow reads, partial writes,
  - connection resets and refused connects,
  - accept errors,
  - partitions between hosts,
  - DNS answers that change.
- **Replay.** A failing test prints its seed. `GRPC_COMPIO_SIM_SEED=<seed>` reruns that exact run, for debugging with logs.
- **No escape hatches.** Under the cfg, the library must not reach the real clock, real sockets or threads. A lint (`clippy::disallowed_methods`) forbids `std::time::Instant::now`, `std::thread::spawn` and direct `compio::` runtime calls outside `rt`.

**How tests use it:**

- Integration tests are written once against `rt` and run both ways: on real compio (the normal `cargo test`), and under the deterministic runtime with many seeds (`cargo test` with the cfg).
- CI runs 200 seeds per test on every PR and 10,000 in a nightly job.
- Seeds that once found a bug are kept as fixed regression cases.
- The few structures that really cross threads (core-routing inboxes, the shared resolver list) are also checked with `loom`.

## 13. How it is built, and milestones

### Three sources

The work splits by who owns the hard part:

1. **h2 owns the protocol**: framing, HPACK, streams, flow-control accounting, SETTINGS, PING, GOAWAY. We don't reimplement any of it.
2. **tonic's runtime-neutral code gives the API.** We fork it from tonic 0.14.11 and remove `Send` bounds, tower, hyper and tokio. That keeps tonic's exact API and its edge cases (metadata encoding, status mapping, message limits).
   - `status.rs`, `metadata/*`, `request.rs`, `response.rs`, `extensions.rs`: copy, then trim.
   - `codec/{mod,buffer,encode,decode}.rs` and tonic-prost's `codec.rs`: copy, remove `Send`, and rework `Streaming` to read from h2 with our flow-control rule.
   - `server/grpc.rs`, `client/grpc.rs`, `service/{interceptor,router}.rs`: keep the flow of each call type, replace tower's `Service` with our own traits.
   - tonic-build and tonic-prost-build 0.14 templates: emit native `async fn` traits without `Send`.
3. **Oxia's rpc layer gives the transport glue** (oxia-db/oxia, `crates/oxia-common/src/rpc/`):
   - `tcp.rs`: the compio↔h2 I/O shim,
   - `grpc_server/listener.rs`: per-core listener, reuse-port, accept backoff, TCP options, TLS handshake,
   - `grpc_server/head.rs`: request head checks,
   - `grpc_server.rs`: the per-call life cycle, deadlines, the flow-control release rule,
   - `grpc.rs`: framing, deframer, `grpc-timeout`,
   - `connection.rs`: the client connection (lazy dial, redial, keep-alive, deadlines, cancellation).

Load balancing is new code. tonic's is built on tower and doesn't carry over.

Each forked file starts with a line naming its source and version (for example, `Adapted from tonic 0.14.11 src/status.rs`). That way, a later upstream fix can be found and ported.

### Rules for each PR

- Each milestone is one or more draft PRs. Each passes `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `RUSTDOCFLAGS=-D warnings cargo doc` and `cargo test`, on Linux and macOS.
- New code: at most about 500 lines of non-test code per PR.
- Forked code is larger, so its PR description carries a diff against the upstream file, and the review is of that diff.

### 0.1.0: the fundamentals (on par with tonic 0.1, plus deadlines and keep-alive)

0. **Workspace and CI.** Workspace, crates, CI on Linux and macOS, MSRV job, `THIRD-PARTY.md`.
1. **Core types** (fork). `MetadataMap` and friends, `Status`/`Code`, `Request`/`Response`/`Extensions`.
2. **Codec** (fork plus Oxia). `Codec`/`Encoder`/`Decoder`, `EncodeBuf`/`DecodeBuf`, `ProstCodec`, 5-byte framing and the deframer, `grpc-timeout` parsing and encoding.
3. **Runtime seam and simulator** (section 12a). The internal `rt` module (spawn, sleep, now, connect, listen) over compio, and `grpc-compio-sim`: seeded executor, virtual time, simulated network with faults, seed replay. Every later milestone tests through it.
4. **Server, unary calls.** The call-transport boundary (section 5) and its h2 implementation, I/O shim, `Listener` (reuse-port, backoff, TCP options), `Server::builder`, `Router`, `NamedService`, head checks, `server::Grpc::unary`, Trailers-Only responses, server deadlines, cancellation on reset, graceful shutdown. Tested with a hand-written service and a raw h2 client.
5. **Streaming.** `Streaming<T>` with the flow-control rule (section 7), and server, client and bidi streaming on the server. Test: a held stream doesn't block another stream on the same connection.
6. **Client channel.** `Endpoint`, `Channel`, `client::Grpc` for all four call types, lazy dial and redial with backoff, deadlines, cancellation, wait-for-ready, HTTP/2 keep-alive pings on both sides, and the server's keep-alive rules (section 6).
7. **Codegen.** `grpc-compio-build`, the helloworld and routeguide examples. From here, tests use generated code.
8. **Interceptors, TLS, multi-core.** `Interceptor` and `InterceptedService`, `CallObserver`, rustls on both sides with mutual TLS and the peer's certificate, `run_per_core`, tracing spans.
9. **Name resolution and load balancing** (section 8a). `Resolver` (static list, DNS), `pick_first`, `round_robin`, a balanced `Channel`.
10. **Interop, conformance and benchmarks** (section 12). The interop binaries; the matrix in both directions against C++, Go and Rust (tonic and the grpc crate), with the cached C++ build; the C++ `http2_client`, reconnect, stress and pre-stop harnesses; h2spec; and a first benchmark against C++, Go and tonic. Earlier milestones add their own interop cases as soon as the binaries exist.

Then **0.1.0** goes to crates.io.

### 0.2.0: core routing, HTTP/3 and platform basics

11. **Health and reflection.** `grpc-compio-health` (`Check`, `Watch`, client-side health checks), the reflection service (v1 and v1alpha), with interop against C++, Go and Rust.
12. **Compression.** gzip, deflate and zstd behind features, `send_compressed`/`accept_compressed`, and the four compression interop cases.
13. **More transports through the boundary.** Unix domain sockets and the in-process transport. This proves the transport boundary (section 5) with a second and third implementation before HTTP/3 needs it.
14. **HTTP/3 transport** (`http3` feature, experimental). gRFC G2 on `compio-quic` and its `h3` support: server and client, one QUIC endpoint per core on a reuse-port UDP socket. TLS is required: `http3(true)` without a TLS config is refused by the builder with a clear error, because QUIC always encrypts.
15. **h2 and HTTP/3 together.** One server serves both at the same time on the same port number (TCP and UDP), with the same router and service instances on each core:
    - `alt-svc` on h2 responses, and client discovery, caching and fallback to h2 with backoff,
    - one shutdown signal drains both transports,
    - deadlines, interceptors, observers and flow-control rules are the same on both, checked by running the whole call suite on each transport.

    Tests: our client against our server over each transport and with both enabled; a fallback test with UDP blocked; grpc-dotnet in the HTTP/3 interop matrix.
16. **Core routing, server side, and tap.** `CoreGroup`, `Placement` (hash, buckets, custom), `route_by` with redirect and bounce (section 9), on both transports.
17. **Core routing, client side.** Per-core ports, the `Placement` service, `CoreAwareChannel`, golden `key → core` vectors.

Then **0.2.0** goes to crates.io.

### After 0.2

The goal is a full-featured gRPC implementation. [FEATURES.md](FEATURES.md) lists every component of gRPC C++ core (the reference), cross-checked with grpc-go, grpc-rust and tonic, and gives each one a phase:

- 0.2: core routing and platform basics (core routing, tap, health, reflection, compression, Unix sockets, in-process transport), plus HTTP/3 over QUIC behind an experimental `http3` feature (section 5)
- 0.3: reliability (service config, retry, hedging, channel idle, adaptive windows, proxy, call credentials, certificate reloading, static RBAC)
- 0.4: observability (OpenTelemetry metrics, logging, binary logging, channelz, admin, ORCA)
- 0.5: load-balancing policies (full LB API, weighted round robin, least request, ring hash, priority, weighted target, outlier detection, …)
- 0.6: xDS (client, resolver, cluster policies, RLS, fault injection, LRS, CSDS, xDS credentials)
- 0.7: Google Cloud and token credentials (ALTS, Google default, JWT, OAuth2, STS, C2P, CSM)


### After 0.6: integration with Oxia

Once 0.6 is done, grpc-compio is tested end to end against a real user: Oxia's Rust data server.

- **Where:** a separate, fresh clone of oxia-db/oxia (for example `/workspaces/default/grpc-compio-oxia`), never the shared Oxia checkout or its worktrees.
- **What:** in that clone, the data server's own gRPC layer (`crates/oxia-common/src/rpc/`) is replaced by grpc-compio through a local path dependency. That covers servers, clients, the connection pool, auth interceptors and metrics through `CallObserver`.
- **Tests:**
  - Oxia's own test suite passes on grpc-compio,
  - a local cluster (coordinator and several data servers) serves the Go and Java Oxia clients over h2, and the Rust client,
  - replication between data servers runs over grpc-compio, including over HTTP/3,
  - shard routing uses core routing (`shard-id` metadata as the route key),
  - the same scenarios run under the deterministic runtime.
- **Output:** a report of what worked and what grpc-compio had to change. Changes to Oxia itself are proposed to the Oxia project separately, not pushed from this work.

Windows support is added when compio's IOCP backend is covered by CI, no later than 0.3. Each phase gets its own milestone list when the previous one ships.

## 14. Releases

- Published to crates.io from 0.1.0: `grpc-compio`, `grpc-compio-build` and `grpc-compio-health` (all three names are free today).
- The crates share one version and are released together. Before 1.0, a breaking change bumps the minor version (0.1 → 0.2), as Cargo's semver rules expect.
- Releases are cut from a tag by a CI job that runs the full check suite and `cargo publish` in dependency order. `CHANGELOG.md` is kept by hand.
- The MSRV is raised only in a minor release and noted in the changelog.

## 15. Decisions

No open questions.

Decided:

- The framework is general-purpose. Defaults suit general use, not one application.
- Core routing: one hash (`jump_hash(mix64(key), N)`) shared by client and server. The client uses it to pick the connection to the owner core's port, and the server computes it again and redirects any call that landed on the wrong core. It ships in 0.2, after the fundamentals.
- 0.1 is the fundamentals, on par with tonic 0.1 plus deadlines, keep-alive and basic load balancing.
- Built from h2 (protocol), a fork of tonic's runtime-neutral code (API) and Oxia's transport glue (section 13).
- The crates are published to crates.io from 0.1.
- Generated client methods take `&self`, not tonic's `&mut self` (no tower `poll_ready`; every tonic call site still compiles).
- compio only, built around one runtime per core and one thread per core. No tonic adapter (hosting tonic services, or a channel for tonic clients) and no tonic type conversions: tonic users port to the native API instead.
- Fully async: every API that does I/O or waits is `async`, interceptors included. Builders, codecs and `CallObserver` stay sync (API.md).

## 16. Licensing

The repository is Apache-2.0. Code taken from Oxia's rpc layer (Apache-2.0, "Copyright 2026 The Oxia Authors") keeps that copyright line in the file header, and `THIRD-PARTY.md` lists the files taken from it. Code adapted from tonic (MIT, "Copyright 2019 gRPC authors" as of 0.14) keeps tonic's copyright line in the file header, and `THIRD-PARTY.md` carries tonic's MIT license text and lists the adapted files. The same applies to anything adapted from grpc-go (Apache-2.0) or h2 (MIT).

[compio]: https://github.com/compio-rs/compio
[`h2`]: https://github.com/hyperium/h2
[tonic]: https://github.com/hyperium/tonic
[`http-grpc-status-mapping.md`]: https://github.com/grpc/grpc/blob/master/doc/http-grpc-status-mapping.md
[`interop-test-descriptions.md`]: https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md
