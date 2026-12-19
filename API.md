# grpc-compio public API (sketch)

Status: draft, part of the design review. The API is similar to tonic 0.14 and differs where our model needs it (see "Differences from tonic" at the end). Signatures are proposals, not final.

## What is async

Everything that touches the network or waits is an `async fn`: serving, accepting, connecting, every RPC, reading and writing streams, interceptors, resolvers and shutdown. Nothing in the library blocks a core thread. DNS uses compio's resolver, which runs `getaddrinfo` on compio's blocking pool.

A few things are sync on purpose:

- **Builders and plain types** (`Server::builder()`, `Endpoint`, `Status`, `MetadataMap`, `Request`). They do no I/O.
- **Codecs** (`Encoder::encode`, `Decoder::decode`). Encoding is CPU work on bytes already in memory. Making it async would add overhead to every message, and tonic keeps it sync too.
- **`CallObserver`** (metrics and tracing hooks). They only record and must not hold up a call.
- **`run_per_core`.** It creates the threads and compio runtimes, so it has to be called from outside any runtime. It blocks until every core has stopped. The per-core API under it is async.

No type requires `Send`, except where a value really crosses threads: the `run_per_core` factory, and later the core-routing hand-off.

## Crate layout

```rust
grpc_compio::{Request, Response, Status, Code, Streaming, Extensions, IntoRequest, IntoStreamingRequest}
grpc_compio::metadata::{MetadataMap, MetadataKey, MetadataValue, Ascii, Binary, KeyAndValueRef}
grpc_compio::codec::{Codec, Encoder, Decoder, EncodeBuf, DecodeBuf, ProstCodec}
grpc_compio::service::{Interceptor, InterceptedService, CallObserver, CallInfo, CallSpan}
grpc_compio::transport::{Server, Router, Listener, ListenerOptions, Endpoint, Channel, Error}
grpc_compio::transport::{ServerTlsConfig, ClientTlsConfig, Identity, Certificate}   // feature "tls"
grpc_compio::transport::balance::{Resolver, Address, Policy}
grpc_compio::server::{NamedService, Grpc /* for generated code */}
grpc_compio::client::Grpc                                                            // for generated code
```

`grpc_compio::transport::*` keeps tonic's path, so `use tonic::transport::Server` becomes `use grpc_compio::transport::Server`.

## Core types (forked from tonic)

```rust
impl Status {
    pub fn new(code: Code, message: impl Into<String>) -> Status;
    pub fn ok(..) / cancelled(..) / unknown(..) / invalid_argument(..) / deadline_exceeded(..)
        / not_found(..) / already_exists(..) / permission_denied(..) / resource_exhausted(..)
        / failed_precondition(..) / aborted(..) / out_of_range(..) / unimplemented(..)
        / internal(..) / unavailable(..) / data_loss(..) / unauthenticated(..) -> Status;
    pub fn with_details(code: Code, message: impl Into<String>, details: Bytes) -> Status;
    pub fn with_metadata(code: Code, message: impl Into<String>, metadata: MetadataMap) -> Status;
    pub fn code(&self) -> Code;
    pub fn message(&self) -> &str;
    pub fn details(&self) -> &[u8];
    pub fn metadata(&self) -> &MetadataMap;
    pub fn metadata_mut(&mut self) -> &mut MetadataMap;
}

impl<T> Request<T> {
    pub fn new(message: T) -> Request<T>;
    pub fn get_ref(&self) -> &T;
    pub fn get_mut(&mut self) -> &mut T;
    pub fn into_inner(self) -> T;
    pub fn metadata(&self) -> &MetadataMap;
    pub fn metadata_mut(&mut self) -> &mut MetadataMap;
    pub fn extensions(&self) -> &Extensions;
    pub fn extensions_mut(&mut self) -> &mut Extensions;
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Request<U>;
    pub fn set_timeout(&mut self, timeout: Duration);          // client: sends grpc-timeout
    pub fn set_wait_for_ready(&mut self, wait: bool);          // client, new (gRPC wait-for-ready)
    pub fn deadline(&self) -> Option<Instant>;                 // server, new
    pub fn remote_addr(&self) -> Option<SocketAddr>;           // server
    pub fn peer_certs(&self) -> Option<Rc<Vec<CertificateDer<'static>>>>; // server, feature "tls"
}

impl<T> Response<T> {
    pub fn new(message: T) -> Response<T>;
    pub fn get_ref(&self) -> &T;
    pub fn into_inner(self) -> T;
    pub fn metadata(&self) -> &MetadataMap;
    pub fn metadata_mut(&mut self) -> &mut MetadataMap;
}
```

## Streams

```rust
impl<T> Streaming<T> {
    pub async fn message(&mut self) -> Result<Option<T>, Status>;      // releases window as it returns
    pub async fn trailers(&mut self) -> Result<Option<MetadataMap>, Status>;
    pub fn buffered_bytes(&self) -> usize;                             // new: received, not yet released
    pub fn is_end_stream(&self) -> bool;                               // new
}
impl<T> futures_core::Stream for Streaming<T> { type Item = Result<T, Status>; }
```

Outgoing streams are any `futures_core::Stream<Item = Result<T, Status>>` (server) or `Stream<Item = T>` (client), with no `Send` bound.

## Codec (sync, forked from tonic)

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
    type Item;
    type Error: From<std::io::Error>;
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error>;
}
pub trait Decoder {
    type Item;
    type Error: From<std::io::Error>;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error>;
}
pub struct ProstCodec<E, D>;   // feature "prost", default
```

## Server

Generated from `.proto` by `grpc-compio-build`:

```rust
pub trait Greeter: 'static {
    async fn say_hello(&self, request: Request<HelloRequest>) -> Result<Response<HelloReply>, Status>;

    type ListFeaturesStream: Stream<Item = Result<Feature, Status>> + 'static;
    async fn list_features(&self, request: Request<Rectangle>)
        -> Result<Response<Self::ListFeaturesStream>, Status>;

    async fn record_route(&self, request: Request<Streaming<Point>>)
        -> Result<Response<RouteSummary>, Status>;

    type RouteChatStream: Stream<Item = Result<RouteNote, Status>> + 'static;
    async fn route_chat(&self, request: Request<Streaming<RouteNote>>)
        -> Result<Response<Self::RouteChatStream>, Status>;
}

impl<T: Greeter> GreeterServer<T> {
    pub fn new(inner: T) -> Self;
    pub fn from_rc(inner: Rc<T>) -> Self;
    pub fn with_interceptor<I: Interceptor>(inner: T, interceptor: I) -> InterceptedService<Self, I>;
    pub fn max_decoding_message_size(self, limit: usize) -> Self;   // default 4 MiB
    pub fn max_encoding_message_size(self, limit: usize) -> Self;   // default usize::MAX
}
impl<T: Greeter> NamedService for GreeterServer<T> { const NAME: &'static str = "helloworld.Greeter"; }
```

Builder and serving:

```rust
impl Server {
    pub fn builder() -> Server;
    pub fn http2_keepalive_interval(self, interval: Option<Duration>) -> Self;  // default None
    pub fn http2_keepalive_timeout(self, timeout: Duration) -> Self;            // default 20 s
    pub fn initial_stream_window_size(self, size: u32) -> Self;                 // default 1 MiB
    pub fn initial_connection_window_size(self, size: u32) -> Self;             // default 16 MiB
    pub fn max_concurrent_streams(self, max: Option<u32>) -> Self;
    pub fn max_frame_size(self, size: Option<u32>) -> Self;
    pub fn max_connection_idle(self, d: Option<Duration>) -> Self;              // new
    pub fn max_connection_age(self, d: Option<Duration>) -> Self;               // new
    pub fn max_connection_age_grace(self, d: Option<Duration>) -> Self;         // new
    pub fn timeout(self, timeout: Duration) -> Self;                            // cap on every call's deadline
    pub fn tcp_nodelay(self, enabled: bool) -> Self;                            // default true
    pub fn tcp_keepalive(self, keepalive: Option<Duration>) -> Self;
    pub fn tls_config(self, config: ServerTlsConfig) -> Result<Self, Error>;   // feature "tls"
    pub fn observer(self, observer: impl CallObserver) -> Self;                 // new
    pub fn add_service<S: NamedService + Service>(&mut self, svc: S) -> Router;
}

impl Router {
    pub fn add_service<S: NamedService + Service>(self, svc: S) -> Router;
    pub async fn serve(self, addr: SocketAddr) -> Result<(), Error>;
    pub async fn serve_with_shutdown(self, addr: SocketAddr, signal: impl Future<Output = ()>) -> Result<(), Error>;
    pub async fn serve_with_listener(self, listener: Listener, signal: impl Future<Output = ()>) -> Result<(), Error>;
}

impl Listener {
    pub async fn bind(addr: SocketAddr, options: ListenerOptions) -> io::Result<Listener>;
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Listener>;
    pub fn local_addr(&self) -> io::Result<SocketAddr>;
}
impl ListenerOptions {
    pub fn reuse_port(self, enabled: bool) -> Self;
    pub fn configure(self, f: impl FnOnce(&socket2::Socket) -> io::Result<()> + 'static) -> Self;
}

/// Sync on purpose: starts `cores` threads, one compio runtime each, and blocks until all stop.
pub fn run_per_core<F>(cores: usize, addr: SocketAddr, factory: F) -> Result<(), Error>
where F: Fn(CoreId) -> Router + Send + Sync + 'static;
```

Example (one core):

```rust
#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    Server::builder()
        .add_service(GreeterServer::new(MyGreeter::default()))
        .serve("[::1]:50051".parse()?)
        .await?;
    Ok(())
}
```

## Client

```rust
impl Endpoint {
    pub fn from_static(s: &'static str) -> Endpoint;
    pub fn from_shared(s: impl Into<Bytes>) -> Result<Endpoint, Error>;
    pub fn connect_timeout(self, d: Duration) -> Self;
    pub fn timeout(self, d: Duration) -> Self;                       // default deadline per call
    pub fn tcp_nodelay(self, enabled: bool) -> Self;
    pub fn tcp_keepalive(self, d: Option<Duration>) -> Self;
    pub fn http2_keep_alive_interval(self, d: Duration) -> Self;
    pub fn keep_alive_timeout(self, d: Duration) -> Self;
    pub fn keep_alive_while_idle(self, enabled: bool) -> Self;
    pub fn initial_stream_window_size(self, size: Option<u32>) -> Self;
    pub fn initial_connection_window_size(self, size: Option<u32>) -> Self;
    pub fn tls_config(self, config: ClientTlsConfig) -> Result<Self, Error>;   // feature "tls"
    pub fn user_agent(self, ua: impl TryInto<HeaderValue>) -> Result<Self, Error>;
    pub async fn connect(&self) -> Result<Channel, Error>;
    pub fn connect_lazy(&self) -> Channel;
}

#[derive(Clone)]     // an Rc inside, !Send: one per core
pub struct Channel;
impl Channel {
    pub fn balance_list(endpoints: impl IntoIterator<Item = Endpoint>) -> Channel;     // round_robin
    pub fn balance_with(template: Endpoint, resolver: impl Resolver, policy: Policy) -> Channel;
}

pub trait Resolver: 'static {
    /// Waits for the next address list. The first call returns as soon as one is known.
    async fn next(&mut self) -> Result<Vec<Address>, Error>;
}
pub struct DnsResolver;   // DnsResolver::new("my-svc.ns.svc:50051"), re-resolves every 30 s and on failure
pub enum Policy { PickFirst, RoundRobin }
```

Generated client. Methods take `&self`, which accepts every call site written for tonic's `&mut self`:

```rust
impl GreeterClient<Channel> {
    pub async fn connect(dst: impl TryInto<Endpoint>) -> Result<Self, Error>;
}
impl<T: GrpcService> GreeterClient<T> {
    pub fn new(inner: T) -> Self;
    pub fn with_interceptor<I: Interceptor>(inner: T, interceptor: I) -> GreeterClient<InterceptedService<T, I>>;
    pub fn max_decoding_message_size(self, limit: usize) -> Self;
    pub fn max_encoding_message_size(self, limit: usize) -> Self;

    pub async fn say_hello(&self, request: impl IntoRequest<HelloRequest>)
        -> Result<Response<HelloReply>, Status>;
    pub async fn list_features(&self, request: impl IntoRequest<Rectangle>)
        -> Result<Response<Streaming<Feature>>, Status>;
    pub async fn record_route(&self, request: impl IntoStreamingRequest<Message = Point>)
        -> Result<Response<RouteSummary>, Status>;
    pub async fn route_chat(&self, request: impl IntoStreamingRequest<Message = RouteNote>)
        -> Result<Response<Streaming<RouteNote>>, Status>;
}
```

Example:

```rust
let client = GreeterClient::connect("http://[::1]:50051").await?;
let mut request = Request::new(HelloRequest { name: "compio".into() });
request.set_timeout(Duration::from_secs(1));
let reply = client.say_hello(request).await?;
```

## Interceptors and observers

```rust
/// Async, unlike tonic's. Runs on the core that handles the call.
pub trait Interceptor: 'static {
    async fn call(&self, request: Request<()>) -> Result<Request<()>, Status>;
}

/// tonic-style sync closures still work unchanged.
impl<F> Interceptor for F where F: Fn(Request<()>) -> Result<Request<()>, Status> + 'static { .. }

/// Sync hooks for metrics and tracing. Sees the end of each call, which an interceptor can't.
pub trait CallObserver: 'static {
    type Span: CallSpan;
    fn on_start(&self, call: &CallInfo<'_>) -> Self::Span;   // method, metadata, peer, call type
}
pub trait CallSpan: 'static {
    fn on_message_received(&self) {}
    fn on_message_sent(&self) {}
    fn on_end(self, status: &Status, elapsed: Duration);
}
```

Difference from tonic: tonic's closure interceptors are `FnMut`. Ours are `Fn`, because services are shared through `Rc` and called concurrently. A closure that keeps state uses `Cell` or `RefCell`.

## Build crate

```rust
// build.rs
fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::configure()
        .build_server(true)
        .build_client(true)
        .codec_path("grpc_compio::codec::ProstCodec")   // the default
        .compile_protos(&["proto/helloworld.proto"], &["proto"])?;
    Ok(())
}
```

Plus `grpc_compio::include_proto!("helloworld")`, as in tonic.

## Errors

- RPC failures are always `Status`, as in tonic.
- Setup and transport failures (bind, connect, TLS config) are `grpc_compio::transport::Error`, which wraps the source and implements `std::error::Error`.
- All error types are built with `thiserror`. Each error enum is `#[non_exhaustive]`, so new variants are not breaking changes.

## Coming in 0.2 (core routing, section 9 of DESIGN.md)

```rust
pub struct CoreGroup;                               // N cores, one inbox each
pub trait Placement: Send + Sync + 'static { fn core_of(&self, key: u64) -> Option<CoreId>; }
pub struct HashPlacement;                           // jump_hash(mix64(key), N)
pub struct BucketPlacement;                         // reassignable buckets
impl Server { pub fn core_group(self, group: &CoreGroup, me: CoreId) -> Self;
              pub fn route_by(self, placement: impl Placement,
                              key: impl Fn(&str, &MetadataMap) -> Option<u64> + 'static) -> Self; }
pub struct CoreAwareChannel;                        // client: picks the owner core's connection
```

## Differences from tonic

tonic's API is the starting point. We change it where the per-core model, `!Send` handlers or correctness need it. Each difference and its reason:

- **No `Send` or `Sync` anywhere by default.** Handlers own per-core state (`Rc`, `RefCell`). `Send` is required only where a value really crosses threads (the `run_per_core` factory, the core-routing hand-off).
- **Native `async fn` in service traits,** not `#[async_trait]`. No boxing, no `Send` futures.
- **Client methods take `&self`,** not `&mut self`. There's no tower `poll_ready`, and a `Channel` already supports concurrent calls. Every tonic call site still compiles.
- **`Interceptor` is async and takes `&self`** (tonic's is a sync `FnMut`). Async work such as token checks needs it, and services are shared through `Rc`, so a stateful closure uses `Cell` or `RefCell`. Sync `Fn` closures still work.
- **`CallObserver` instead of tower layers.** There's no tower, and a hook that sees the end of each call is what metrics and tracing need.
- **Serving is per core.** `serve_with_listener` takes a per-core `Listener` (reuse-port, port-per-core, socket hook), and `run_per_core` starts one runtime per core from a factory. tonic serves from one multi-threaded runtime.
- **`Channel` is `!Send` and belongs to one core.** For several cores, make one per core. tonic's `Channel` is shared across threads.
- **`Streaming` exposes flow control** (`buffered_bytes`, `is_end_stream`), and window space comes back only when a message is taken.
- **More on `Request`:** `deadline()` on the server, `set_wait_for_ready()` on the client, and `remote_addr()` without a transport-specific connect-info type.
- **More on the server builder:** `max_connection_idle`, `max_connection_age` and `max_connection_age_grace` (from grpc-go). The defaults are 1 MiB per stream and 16 MiB per connection, so one held stream can't stall a connection.
- **`GreeterServer::from_rc`** instead of `from_arc`.
- **Errors:** `Status` sources are `Rc<dyn Error>`, not `Arc<dyn Error + Send + Sync>`.
- **No tower, hyper or tokio types** in any public signature. The transport is compio and h2.
- **0.2:** core routing (`CoreGroup`, `Placement`, `route_by`, `CoreAwareChannel`) has no tonic counterpart.
