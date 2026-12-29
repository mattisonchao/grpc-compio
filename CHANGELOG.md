# Changelog

The notable changes of each release, from 0.8.0 on; older releases are on [GitHub Releases](https://github.com/mattisonchao/grpc-compio/releases). Each entry is drafted by `just release-notes <milestone>`; its Highlights and Upgrading sections are written by hand.

## [0.14.0] - 2026-12-29

### Highlights

grpc-compio 0.14 has one API around a call, `Interceptor`, where 0.13 had layers and interceptors, and lets handlers that change state run to their end with `shielded()`. It also fixes what turned up since 0.13.0: an HTTP/3 memory leak, connections closed over a harmless race, and servers that couldn't start again right after a crash. The fixes prepared for a 0.13.1, which was never published, are all here.

- **One API around a call.** `Interceptor` does what `Layer` did, and `ClientInterceptor` what `ClientLayer` did: async code around the whole call, before and after the handler. A plain check is an async closure, `Server::builder().interceptor(async |call: &mut Call| ..)`: it sees the method, the authority and the metadata, may wait, and changes the call in place. `InterceptedService` wraps one service or one client with either. Upgrading has every old name with its replacement.
- **Handlers that must finish.** `ChangesServer::new(changes).shielded()` lets a service's handlers run on to their end after the client is gone or the deadline passed, where they are otherwise dropped at the `await` they are in. The client sees the call end as before, and the handler hears of it from `Request::caller_gone()`. Such a handler still counts against the server's limits, and a shutdown waits for it, up to its grace. It is off by default, and meant for callers you trust.
- **HTTP/3 no longer leaks memory on long-lived connections.** compio-quic queues a waker each time an accept is polled and finds nothing, so an HTTP/3 connection's queue grew with every wake, by about 35 bytes per call, on servers and clients alike. On a server that also serves HTTP/2 over TLS, those wakes counted too.
- **DATA behind a client's own RST_STREAM no longer closes the connection.** A client that reset a call while its DATA was on the way could make the server answer GOAWAY `PROTOCOL_ERROR`, which failed every other call on the connection. gRPC Java clients do this when a client-streaming call ends early.
- **Starting, and starting again.** A server started again at once after a crash no longer fails with "Address already in use": with io_uring the kernel closes a dead process's sockets a few milliseconds late, and the server now waits up to a second for its port. Slots fail to start on a port another process listens on, where they silently shared it. `[::]` takes IPv4 clients whatever the system's default is, and the accept queue is the system's largest; `Server::listen_only_v6` and `Server::listen_backlog` change either.
- **Tasks a slot stands or falls with.** `SlotContext::spawn` runs a task beside a slot's servers. If it panics or returns an error, the slots stop and the handle returns it.
- **A call moves on when its server dies.** With seeds, `SlotAwareChannel` sends a call marked idempotent again, once, on another server when its own is lost before answering, and the next attempt of a retry policy tries the other servers first. Any other call still fails `UNAVAILABLE`, as it may have run.
- **Less work per call.** A server spends about 7% less CPU on a small call than with 0.13.0, and 2% less on one steered to its slot; one handed to another slot takes 3% more (108 paired rounds on CI). A message is decoded where it was received instead of being copied first, opening a call copies 78% less memory on the client, a slot no longer wakes itself through its eventfd, and a call handed to another slot wakes the slot that accepted it twice instead of three times when it does work after its response.
- **Also:** a generated service answers under a second name (`add_service_named`); `Request::authority()` works on the server; health `Watch` streams end when the server shuts down instead of holding it up; a connection closed for a protocol error is logged as a warning, with the client's address and the reason, at most once a minute per slot; and a forwarding server drops a target it hasn't called for five minutes.

### Upgrading

**Renamed.** The old names still compile, as deprecated aliases, but for the two traits: a trait has no alias that warns, and the compiler names each `impl` to rename.

| 0.13 | 0.14 |
|---|---|
| `Server::layer(l)`, `Router::layer(l)` | `Server::interceptor(l)`, `Router::interceptor(l)` |
| `Channel::layer(l)`, `SlotAwareChannel::layer(l)` | `Channel::interceptor(l)`, `SlotAwareChannel::interceptor(l)` |
| `service::Layered::new(service, l)` | `service::InterceptedService::new(service, l)`; `Layered::layer()` is `interceptor()`, with no alias |
| grpc-compio-fault `FaultLayer` | `FaultInterceptor` |
| grpc-compio-orca `client::LoadReportLayer` | `client::LoadReportInterceptor` |
| `impl service::Layer for T` | `impl service::Interceptor for T`; nothing else in it changes. No alias |
| `impl service::ClientLayer for T` | `impl service::ClientInterceptor for T`; nothing else in it changes. No alias |

**Removed**, with the replacement. `service::Interceptor` keeps its name with another signature, so the compiler finds each use:

| 0.13 | 0.14 |
|---|---|
| A server's interceptor: a function `fn(Request<()>) -> Result<Request<()>, Status>`, or a closure of that shape | An async function or closure over the call, which it changes in place: `async fn check(call: &mut Call) -> Result<(), Status>`, `async \|call: &mut Call\| Ok(())` |
| A client's interceptor of the same shape | An async function or closure over the call's path and its request: `async \|path: &str, request: &mut Request<()>\| Ok(())` |
| `impl Interceptor for T`, with `call(&self, request: Request<()>) -> Result<Request<()>, Status>` | On a server, `impl Interceptor for T`, with `call(&self, call: Call, next: Next<'_>) -> Status`. On a client, `impl ClientInterceptor for T`, with `call(&self, path: &str, request: Request<()>, next: ClientNext<'_>) -> Result<ClientStream, Status>`. Go on with `next.run(..).await`, or return the status |
| `server.layer(InterceptorLayer::new(f))`, `service::interceptor(f)`, `service::Intercept(f)` | `server.interceptor(f)`: nothing to wrap |
| `channel.layer(InterceptorLayer::new(f))` | `channel.interceptor(f)` |
| `XServer::with_interceptor(svc, f)`, `XClient::with_interceptor(channel, f)`, `InterceptedService::new(s, f)` | The same, with the new `f` |
| A client's type that names a function pointer: `XClient<InterceptedService<Channel, fn(Request<()>) -> ..>>` | `XClient<Channel>`, made with `channel.interceptor(f)`; or a type that implements `ClientInterceptor`. An async function has no such pointer |
| `server.authenticate(InterceptorLayer::new(f))` | `server.authenticate(async \|request: &mut RequestHead<'_>\| ..)`. A check can't change the call's metadata: that part moves into an `Interceptor`, which finds the identity the check added in `call.extensions()`. A header added there reaches the handler, but no longer the server's router (`route_by`), which runs before it |

What a server's closure read from its `Request<()>` is on the `Call`:

| 0.13 | 0.14 |
|---|---|
| `request.metadata()`, `request.metadata_mut()` | `call.headers()`, `call.headers_mut()`: the `http::HeaderMap` itself |
| `request.metadata().get_bin(key)` | `MetadataMap::from_headers(call.headers().clone()).get_bin(key)` |
| `request.extensions()`, `extensions_mut()`, `deadline()`, `local_addr()`, `remote_addr()`, `peer_certs()`, `peer_cred()`, `auth_info()` | The same names on `call` |
| not to be seen | `call.path()`, `call.authority()`, `call.call_type()` |
| `Ok(request)` | `Ok(())` |

A server's, before and after:

```rust
// 0.13
fn check(mut request: Request<()>) -> Result<Request<()>, Status> {
    match request.metadata().get("authorization") {
        Some(token) if token == "Bearer alice" => {
            request.extensions_mut().insert(User("alice"));
            Ok(request)
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}
let server = Server::builder().layer(InterceptorLayer::new(check));

// 0.14
async fn check(call: &mut Call) -> Result<(), Status> {
    match call.headers().get("authorization") {
        Some(token) if token == "Bearer alice" => {
            call.extensions_mut().insert(User("alice"));
            Ok(())
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}
let server = Server::builder().interceptor(check);
```

A client's:

```rust
// 0.13
let client = EchoClient::with_interceptor(channel, move |mut request: Request<()>| {
    request.metadata_mut().insert("authorization", token.clone());
    Ok(request)
});

// 0.14
let client = EchoClient::with_interceptor(channel, async move |_: &str, request: &mut Request<()>| {
    request.metadata_mut().insert("authorization", token.clone());
    Ok(())
});
```

**What behaves differently:** an interceptor around a client (`with_interceptor`, `InterceptedService`) that panics fails its call `UNKNOWN`, as one on a channel always did. It took the caller's task with it.

**Other changes in behaviour:**

- A server on slots fails to start, with `Error::Bind` (`AddrInUse`), on a port another process still holds after a second, even one that set `SO_REUSEPORT`. To run a new process beside the old one on one port, give each slot a listener of its own, `Listener::bind(addr, ListenerOptions::new().reuse_port(true))`, through `Server::listener`.
- A port that stays in use fails the start of any server a second later than before.
- `[::]` takes IPv4 clients too where the system says otherwise (`net.ipv6.bindv6only=1`); `Server::listen_only_v6(true)` keeps IPv6 alone.
- A decoded `bytes` field that is a `Bytes` shares the buffer it was received in, as in tonic. Copy it (`Bytes::copy_from_slice`) before keeping it for long.
- A generated server set as the fallback answers any service's method of the same name, where it answered `Unimplemented` to every service but its own.
- A health `Watch` stream ends with `CANCELLED` when its server starts to shut down.
- A connection the server closes for an error it raised is logged at warn, where it was debug.

<!-- override #243 [Testing]: The `framing` fuzz target builds again, and CI builds the fuzz targets on every pull request -->
<!-- override #244 [Added and improved]: A connection the server closes for an error is logged as a warning, with the client's address and the reason -->
<!-- override #246 [Added and improved]: A slot no longer wakes itself through its eventfd on every call -->
<!-- override #247 [Fixed]: A forwarding server drops the channels of a target it hasn't called for five minutes, where it kept every target's forever -->
<!-- override #254 [Added and improved]: A message is decoded where it was received, without copying it first -->
<!-- override #256 [Added and improved]: A server call's task is a third of the size, so spawning it copies less -->
<!-- override #259 [Added and improved]: Opening a call copies 78% less memory on the client -->
<!-- override #261 [Fixed]: DATA behind a client's own RST_STREAM no longer closes the HTTP/2 connection -->
<!-- override #267 [Fixed]: Listening sockets take both IP versions on an IPv6 address, and the system's largest accept queue -->
<!-- override #269 [Breaking changes]: One API around a call: `Interceptor` and `ClientInterceptor`, with what `Layer` and `ClientLayer` did -->
<!-- override #271 [Added and improved]: Shielded services, whose handlers run on after the client is gone or the deadline passed -->
<!-- override #278 [Fixed]: A server started again right after a crash no longer fails with "Address already in use" -->
<!-- refs #244: 5c109b56 d1fb024d -->
<!-- refs #246: f5e1243c -->
<!-- refs #254: c8fd781c f89ec08c -->
<!-- refs #256: 830a6d61 -->
<!-- refs #259: bb13d155 3b3979e9 dd40da46 -->
<!-- refs #261: 46bbc64b 328315a4 -->
<!-- refs #271: 66464a34 709186f5 ecc9109c c744ad12 4fa3317b -->
<!-- refs #278: 54440917 -->

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.14.0; edits between the markers are overwritten -->

### Breaking changes

- One API around a call: `Interceptor` and `ClientInterceptor`, with what `Layer` and `ClientLayer` did (#269; 96907c7e, 4c93b473, 557dce2d, c41380d0, fcacccc7, 0f491d80, 227ced84, 9b66b374)

### Fixed

- A forwarding server drops the channels of a target it hasn't called for five minutes, where it kept every target's forever (#247; 21544848)
- DATA behind a client's own RST_STREAM no longer closes the HTTP/2 connection (#261; bc6a4b7c, a89fed4c, 46bbc64b, 328315a4)
- Listening sockets take both IP versions on an IPv6 address, and the system's largest accept queue (#267; 2634f512)
- A server started again right after a crash no longer fails with "Address already in use" (#278; d5eb2b31, 54440917)

### Added and improved

- A connection the server closes for an error is logged as a warning, with the client's address and the reason (#244; 90528fa7, 5c109b56, d1fb024d)
- A slot no longer wakes itself through its eventfd on every call (#246; f5e1243c)
- A message is decoded where it was received, without copying it first (#254; c8fd781c, f89ec08c)
- A server call's task is a third of the size, so spawning it copies less (#256; 830a6d61)
- Opening a call copies 78% less memory on the client (#259; bb13d155, 3b3979e9, dd40da46)
- Shielded services, whose handlers run on after the client is gone or the deadline passed (#271; 66464a34, 709186f5, ecc9109c, c744ad12, 4fa3317b)

### Testing

- The `framing` fuzz target builds again, and CI builds the fuzz targets on every pull request (#243; 5ac21ec6, c4309b46)
- tests: HTTP/3 beside an own listener picks again when its UDP twin is taken (95c23d86)
- tests: no port is picked free and then bound again unguarded (25e3f1d4)
- tests: the slow-reader check waits for the server to stop, not 500 ms (47ffa8cb)
- tests: the redirect sim scenario follows redirects through SlotAwareChannel (3a0e88d1)
- tests: a Host that is no authority leaves a served Request without one (b968d7df)
- tests: slot tasks spawned before the slot watches them stop it too (2399eebd)
- tests: a piece the relay holds for room goes on before the next one (18812b94)
- tests: a sim scenario loses a server with calls in flight (c912600f)
- tests: a sim scenario hands calls between slots under faults (ac5d9091)
- tests: a call is cancelled once the server has it (76adf308)
- tests: only the call that sleeps meets the 50 ms cap (07ad78f6)
- tests: two tests no longer need a fast machine (1041a149)

### Dependencies

- build(deps): bump the cargo-minor-and-patch group with 6 updates (8b996ced)
- build(deps): bump actions/setup-node (9869ecf5)
- build(deps): bump nix from 0.31.4 to 0.32.0 (9c2d259a)

### Other

- server: HTTP/3 accepts no longer queue a waker per poll (37e82c88)
- client: the HTTP/3 connection no longer queues a waker per call (4ee94f4c)
- http3: tests for the accept gate's remaining paths (d3ecbaca)
- lint: the lints clippy 1.101 adds (d8c560bf)
- ci: the fuzz targets build keeps -D warnings (c19a1423)
- server, build: a generated server answers its methods under a second name (12b491fd)
- server: Request::authority answers the call's authority on the server (c6184e24)
- health: Watch streams end CANCELLED when their server's shutdown starts (15e92182)
- server: slots fail to start on a port another socket listens on (5520b4e3)
- server: slots wait up to a second for a held port before failing (f0d6d287)
- server: SlotContext::spawn runs a task the slot stands or falls with (17d2eb1b)
- version: main moves to 0.14.0 (6800c393)
- ci: the macOS retry leaves a run alone that a newer one replaced (ba7446f7)
- client: a call lost with its server moves to another when it may run twice (73aa32fd)
- server: a handed-off call ends with its last frame (3e2cd9c2)
- server: Server::listen_backlog and Server::listen_only_v6 (0a56adfe)
- client: slot_aware.rs back within the file-size budget (48a0e8bd)
- benches: a benchmark server stops when its far end cannot start (3ba593f2)
- benches: only runs whose slots share the work are compared (c0bcb6f7)
- server: what the server notes of a call is one extension (74f392e4)
- server: the tasks of a slot are gone before the slot ends (51c5738e)

<!-- END GENERATED -->

## [0.13.0] - 2026-12-23

### Highlights

grpc-compio 0.13 extends slot routing from the slots of one server to the servers of a cluster: a server whose placement says another server owns a call's key redirects the client there, or forwards the call itself, and `SlotAwareChannel` finds each key's server from a few seeds. It also renames, hides or removes the public items that came from one implementation's shape or leaked from tests, after tonic's names where tonic has the item; Upgrading lists every one with its replacement.

- **Route-based discovery.** A `Placement` can answer `Lookup::Remote(RemoteTarget)`: another server (`host:port`), optionally its slot and the `KeyRange` the answer covers. The server doesn't run the call and reads none of its body: it ends it `UNAVAILABLE` with `grpc-compio-redirect-to`, `-slot` and `-range` trailers, so resending it is always safe. The target checks the key again, so a stale range costs another redirect, never a call run by the wrong server.
- **`SlotAwareChannel` over many servers.** `.seeds([..])` gives it servers to start from. It sends `grpc-compio-redirect: 1`, follows redirects (`max_redirects`, 3 by default), remembers each range's server in a bounded LRU (`range_memory`, 8 MiB), and reopens a stream redirected before its first response message without the app noticing. A server that can't be reached is forgotten, and the call goes to the next seed. Clients need no assignment feed of their own.
- **Forwarding.** `Server::remote_calls(RemoteCalls::Forward | Auto | Redirect)` lets a server relay such a call to its owner for clients that don't follow redirects (`Auto`: redirect the clients that do). The relay streams all four call kinds through unread, carries the deadline and cancellation, and never forwards a call twice (`grpc-compio-forwarded`). `Server::forward_endpoint` sets the endpoint per target (TLS, timeouts). The target authenticates the call again, and sees the forwarding server's mTLS identity, not the client's.
- **Bridges on every transport.** HTTP/3 and HTTP/1.1 calls routed to `Route::Bridge` now cross a `ServerBridge`, relayed by the slot that accepted them; they were refused `UNAVAILABLE`.
- **A smaller, tonic-shaped API.** `Endpoint::origin`, `InterceptorLayer`, `Channel::balance_channel` and the keepalive names follow tonic; Go-shaped names (`SecurityLevel`, `AuthType`, `DialTarget`, `RequestInfo`) get plain ones. The old names stay as deprecated aliases. Each type has one path (`transport::` keeps only `Error`, the TLS configs and the handshakers), the load-balancing policy author's layer and the call filters move to hidden, unstable `__internal` modules, and the admin services have one entry point, `grpc_compio_channelz::admin`.

### Upgrading

**Renamed.** The old names still compile, as deprecated aliases, and will be removed in a later release:

| 0.12 | 0.13 |
|---|---|
| `Endpoint::authority(authority)` | `Endpoint::origin(uri)`: the `:authority` comes from the origin's authority |
| `SecurityLevel::{NoSecurity, IntegrityOnly, PrivacyAndIntegrity}` | `Protection::{None, Integrity, Privacy}` |
| `AuthType` | `AuthKind` |
| `AuthInfo::auth_type()`, `AuthInfo::security_level()` | `AuthInfo::kind()`, `AuthInfo::protection()` (also on `CredentialsRequest`) |
| grpc-compio-alts `AltsContext::security_level()` | `AltsContext::protection()` |
| `RequestInfo` (what call credentials see) | `CredentialsRequest` |
| `client::DialTarget` | `client::ConnectTarget` |
| `Server::http2_keepalive_min_time` | `Server::http2_keepalive_min_interval` |
| `Server::http2_keepalive_permit_without_stream` | `Server::http2_keepalive_permit_while_idle` |
| `service::Intercept`, `Intercept::new(f)` | `service::InterceptorLayer`, `InterceptorLayer::new(f)` or `service::interceptor(f)` |

**Removed**, with the replacement:

| 0.12 | 0.13 |
|---|---|
| `transport::Server`, `transport::server`, `transport::Channel`, `transport::Endpoint` | `server::Server` (and `server::Router`), `client::Channel`, `client::Endpoint`. `transport::` keeps `Error`, the TLS configs and the handshakers |
| `Channel::balanced(template, resolver).policy(p).registry(r).build()`, `client::Balanced` | `Channel::balance_with(template, resolver, policy)`. `XdsResolver` brings the xDS and RLS policies itself (its new `load_store` says where clusters report load); any other resolver gets a registry with `client::__internal::WithRegistry::new(resolver, registry)` |
| `server.layer(FromInterceptor(f))` before routing, `FromInterceptor` | `server.authenticate(InterceptorLayer::new(f))`: `InterceptorLayer` is an `Authenticate` |
| `grpc_compio_xds::admin`, `add_admin_services(server, &channelz, csds)` | `grpc_compio_channelz::admin::AdminServices::new(&channelz).add_service(csds.into_server()).add_to(server)` |
| grpc-compio-xds `lb::rls_policy`, `XdsResolver::dynamic_clusters`, `XdsConfigSelector::routes` | none: they only exposed the modules that became private |

**Hidden or internal.** These move out of the documented API. What has a hidden path stays usable from it as unstable API, for crates that write load-balancing policies, resolvers or filters (as grpc-compio-xds, -rls and -grpclb do):

| 0.12 | 0.13 |
|---|---|
| `client::ManualResolver` | the `test-util` feature. To change a channel's endpoints by hand, use `Channel::balance_channel(capacity)`, which returns the channel and a `BalanceSender` taking `Change::Insert(key, endpoint)` and `Change::Remove(key)`, as tonic's |
| The policy and resolver author's layer: `NameResolver`, `ResolverUpdate`, `ResolvedEndpoint`, `ResolverBuilder`, `TargetUri`, `LoadBalancer`, `EndpointPicker`, `PolicyBuilder`, `LbConfig`, `Registry`, `Output`, `Update`, `ChildManager`, `GracefulSwitch`, `Attributes`, ... | `client::__internal` (hidden, unstable). `client::lb` keeps `Policy`, `ConfiguredPolicy`, `Picker`, `PickInfo`, `Backend`, `SubchannelState` and `LoadReport`; `client::resolver` keeps `Resolver`, `StaticResolver`, `DnsResolver`, `ResolverRegistry`, `Resolution`, `BoxResolver` and `DEFAULT_PORT` |
| The per-call hooks `ConfigSelector`, `CallConfig`, `RouteFilter`, `RouteFilterCall`, `FilterStart`, `FilterRequest`, `RequestHash`; `Channel::set_config_selector` | `client::__internal` (hidden, unstable) |
| `EndpointShardingConfig`, `LazyConfig`, `CHILD_RETENTION` | crate-private |
| `server::CallFilter`; `Server::call_filter`, `Admission::call_filter` | `server::__internal` (hidden, unstable). Refuse calls with `Server::authenticate`, layers or interceptors. `IncomingCall` stays public |
| `server::ConnectionGate`, `Admission`, `Drain`; `Server::connection_gate`, `HttpServer::connection_gate` | `server::__internal` (hidden, unstable). `IncomingConnection` stays public |
| `codec::MessageDeframer` | internal. Code that frames by hand keeps `message_prefix`, `PREFIX_LEN`, `encode_message` and `decode_message` |
| grpc-compio-xds `config`, `routing`, `cluster_tree`, `session` | crate-private |
| grpc-compio-xds's `control-plane` feature | `test-util`; `control-plane` stays as an alias |

**What behaves differently:**

- `Lookup` has a new variant, `Remote(RemoteTarget)`, and is no longer `Copy` (a `RemoteTarget` holds an address). It was already `#[non_exhaustive]`.
- An HTTP/3 or HTTP/1.1 call routed to `Route::Bridge` crosses the bridge; it was refused `UNAVAILABLE`.
- `SlotAwareChannel` sends `grpc-compio-redirect: 1` on every call unless `max_redirects(0)`, and a stream it reopens after a redirect drops the first server's response headers.

### New in 0.13

- `routing::RemoteTarget` (`new(addr)`, `with_slot`, `with_range`, `from_status`, `from_metadata`), `routing::KeyRange` (half-open, `new`, `from_start`, `contains`), `Lookup::Remote`, and `RouteRequest::follows_redirects()`.
- `SlotAwareChannel::seeds`, `max_redirects` and `range_memory`; its unary and server-streaming calls can be routed by the request message (`Route::ReadMessage`), as on the server.
- `Server::remote_calls(RemoteCalls)` and `Server::forward_endpoint(f)`.
- `Channel::balance_channel(capacity)`, `BalanceSender` and `Change`, as tonic's.
- `service::interceptor(f)` and `InterceptorLayer::new(f)`; `InterceptorLayer` is also an `Authenticate`.
- The benchmark has a forwarded workload (`--routing forward`), and `--routing bridge` runs on HTTP/3 too.

### Fixes in detail

- server: a connection the client reset while it waited in the listen backlog no longer ends `serve`. On Linux, accept hands such a connection over and asking for its peer address fails with `ENOTCONN`, which was taken as fatal ("failed to accept connections: Transport endpoint is not connected"): one client that connected and reset (a crash, a dial timeout, `SO_LINGER 0`) took the whole listener down, on real servers and simulated ones. Any error setting up one accepted connection (its addresses; macOS reports such a connection with `EINVAL`) now drops just that connection; only errors from `accept` itself can end `serve`.
- otel: the process's series bound is 1999 series plus the overflow series, within the OpenTelemetry SDK's default cardinality limit of 2000. At 2001 the SDK filed the overflow series under its own overflow, whose total replaced ours: once the bound was reached, every call past it was lost, and the overflow series showed some other series' total.
- server: an HTTP/1.1 connection being shut down now closes once the shutdown's grace (and 1 s) has passed, even if its client stops reading; it waited forever for a client that sent `Connection: close` or more bytes after its request and then stopped reading.
- server: a shutdown no longer cuts short an HTTP/1.1 answer still being written to a kept-alive client.
- Cross-slot wakes in the slot relay (HTTP/3 and HTTP/1.1 hand-offs, bridges), a bridge's wait for its far end, channelz requests and the health reporter now go through the wake gate, as other cross-slot wakes have since 0.12.0: no lost or stuck wakes when many are pending, no wake racing a slot's shutdown, and no abort when a slot panics mid-call.
- Service wrappers forward `is_idempotent` (#235): grpc-compio-orca's `BackendMetrics`, grpc-compio-xds's `AdsServer` and `LrsServer`, and the interop compression wrapper answered the default instead of the wrapped service's, so their idempotent methods were refused in HTTP/3 early data (0-RTT).
- server: stream wrappers forward `send_response` and the read-ahead methods to the stream they wrap.

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.13.0; edits between the markers are overwritten -->

### Fixed

- Service wrappers don't forward is_idempotent (#235; b6dc3af9, c265ed3a)

### Documentation

- docs: RELEASING.md, and the pull request flow in CONTRIBUTING (9076012c)
- docs: route-based discovery, forwarding and bridges on every transport (b53df6c3)

### Testing

- tests: redirects for keys another server owns, on HTTP/2 and HTTP/3 (616a9a65)
- tests: the 0.12 names 0.13 deprecated, and balance_channel's targets (ff871865)
- tests: the otel scenario counts calls past the series bound (eee6694d)
- tests: forward_endpoint, a client gone while the target connects, and more (04347d08)

### Other

- interop: the compression wrapper forwards is_idempotent (e1d9ed4b)
- api: snapshot the is_idempotent forwarders in orca and xds (f69d326b)
- version: main moves to 0.13.0 (eadc09d1)
- routing: Lookup::Remote redirects a call to another server (755478b0)
- routing: a call read for Route::ReadMessage and redirected is still safe to resend (3fb48951)
- sim-e2e: redirected calls run once, on an owner, while keys move between servers (8655c2f6)
- client: Endpoint::origin, tonic's name for the channel's authority (c423bf8c)
- credentials: Protection and AuthKind, plain names for a connection's security (c81b3c76)
- client: ConnectTarget, a plain name for where a Connector connects (26b3f53d)
- credentials: CredentialsRequest, a plain name for what call credentials see (b753deae)
- server: http2_keepalive_min_interval and http2_keepalive_permit_while_idle (c3916416)
- service: InterceptorLayer and interceptor(), tonic's names (9a52b4e4)
- client: Channel::balance_channel, tonic's channel of endpoint changes (f9a2af35)
- just: test-unit and test-integration, the two halves of just test (7ad457f6)
- ci: macOS in a workflow of its own, rerun when GitHub assigns no runner (98291c08)
- ci: three pipelines, Lint, Unit (white box) and Integration (black box, simulation) (dfd87f6b)
- ci: CI – Benchmark, each change against the last release with one client (213a69ba)
- ci: branch-protection.sh, the rulesets that make main pull-request only (070675b0)
- github: pull request template for the new checks, and CODEOWNERS (a1a60ed3)
- server: stream wrappers forward send_response and the read-ahead methods (7ce74a23)
- server: HTTP/3 and HTTP/1.1 calls cross a ServerBridge (27e52d10)
- server: forward calls whose key another server owns (RemoteCalls) (f655fdbd)
- sim-e2e: forwarded calls across machines (ca7d57ec)
- benches: a forwarded workload (--routing forward) (59fa7c87)
- routing: a redirect's trailers are always valid header values (98305428)
- ci: rerun a macOS run GitHub reports as failure when its job got no runner (a50fc3d7)
- client: commit balance::target's tests, which .gitignore hid (ad2b16f5)
- server: a connection reset before it is accepted doesn't stop serving (fb81b887)
- server: an accepted connection that can't be set up never stops serving (a218a7ec)
- otel: the process's series bound leaves room for the overflow series (db239fa8)
- server: test that an ended adapted stream refuses a whole response (7a03de8e)
- client: HintCache holds any value per key (f2e6cf72)
- client: SlotAwareChannel follows redirects across servers (9f06c685)
- client: tests for SlotAwareChannel over many servers (d99c19a3)
- client: SlotAwareChannel routes unary and server-streaming calls by message (f1c74e9b)
- client: a stream that fails unanswered drops its server's ranges (819040b2)
- sim-e2e: route-based discovery through SlotAwareChannel (d70c23f6)
- client: redirect paths covered, and an outgrown request fails its reopen (6961e0d5)
- codec: MessageDeframer becomes internal (7193949c)
- client: the policy-author layer moves to a hidden client::__internal (0471d1a9)
- server: CallFilter moves to a hidden server::__internal (a6bd970c)
- client: ManualResolver moves behind a test-util feature (09ad35ce)
- xds: config, routing, cluster_tree and session become crate-private (2b85ca6c)
- server: forwarding without untested branches, and the relay's unit tests (e25841be)
- server: a unit test for the forwarding relay's own deadline (e8a518af)
- client: unit tests for ManualResolver and an endpoint no shard owns (7f97dde0)
- transport: drop the copies of Server, server, Channel and Endpoint (1c70858f)
- client: Channel::balanced folds into balance_with (0f4c921b)
- server: FromInterceptor gives way to InterceptorLayer as an Authenticate (8f83f06e)
- xds: drop the admin module; CSDS joins grpc_compio_channelz::admin (bfb8e747)
- server: ConnectionGate moves to a hidden server::__internal (0cabbb4d)
- changelog: draft the 0.13.0 entry, undated (8acfd32b)
- benches: a workload the base can't run is "new: no base", not NaN/ok (386ee7ba)
- server: an HTTP/1.1 connection closes once a shutdown's grace has passed (751f9bb1)
- server: a shutdown lets an HTTP/1.1 answer being written finish (257ce7ca)
- changelog: the HTTP/1.1 shutdown fixes (c0ec3a90)
- server: the slot relay wakes across slots through the wake gate (c95d28a1)
- server: a call waiting for a bridge's far end is woken through the wake gate (4361789e)
- channelz: a scope's pump and its readers wake each other through the wake gate (77581ca7)
- health: the reporter wakes each slot's pump through the wake gate (61bc641c)
- changelog: the cross-slot wakes now through the gate (9252d73c)

<!-- END GENERATED -->

## [0.12.0] - 2026-12-23

### Highlights

grpc-compio 0.12 has one way to run servers on several slots, `Slots`, in place of `PerSlot` and the many `serve*` methods, and gives each slot state of its own that other slots can message. It also checks calls before routing them, can route by the request message, serves HTTP/1.1 with hyper, and moves grpc-compio-otel onto nanometer. It changes how every server on slots starts, how any server is given its address, and how grpc-compio-otel is set up; Upgrading has each change.

- **`Slots` and `Slot`.** `Slots::new("api", 4)` names four slots, `add_server` gives each of them a server, once per port, and `serve()` starts them and returns a handle to await. No server accepts a connection before every slot is ready, and when one slot fails, all stop with its error. `Slot` is the same for a single slot.
- **Mailboxes.** A slot can have a `Mailbox`: state its servers call directly, and that other slots, or code outside, send typed messages to. A `SlotBridge` joins the mailboxes of two sets of slots, such as a control slot and the data slots, whichever starts first. `server::Bridge`, which joins two servers, is now `ServerBridge`.
- **`Mailbox::on_shutdown`.** It runs on every slot when a graceful shutdown starts, before any server stops, so an application can end its long streams instead of having its ports wait out their grace.
- **`Placement::resolve` sees the call.** A placement can place an unknown key for a call that may create it, and not for one that only reads it.
- **Authentication before routing.** `Server::authenticate` runs one check that may wait, an `Authenticate`, on every call: after the call filters, before the router, and before any of its body is read. It reads the call's `RequestHead` and can add the caller's identity, which the handler finds in its extensions on whichever slot it runs, also across a `ServerBridge`. A refused call costs no read, placement or hand-off. `FromInterceptor` runs an existing interceptor as the check.
- **Routing by the request message.** A router whose key is only in the request message answers `Route::ReadMessage`: the server reads the call's first message, checked as its handler would check it, and asks the router again with `RouteRequest::message()` set. The handler then reads the message as if nothing had happened, on whichever slot runs the call. HTTP/1.1 (grpc-web) calls are now routed too, by header or by message, on a server with `route_by`; they ran on the accepting slot before. A call whose router doesn't ask takes the path it took before, with no extra allocation or wrapper around its stream; each call's message deframer is about 40 bytes larger (an empty slot for a decompressed copy). An HTTP/3 call relayed to its owner slot is read ahead of it by at most its stream's window, the bound its stream already kept.
- **HTTP/1.1 on hyper, and `HttpServer`.** grpc-web and other HTTP/1.1 requests are served by hyper instead of our own code, with `HEAD` answered without a body and `Content-Length` on known-size responses. With the same `http1` feature, `HttpServer` serves your own `HttpService`s (a metrics page, a status page; an async closure is one) by path, on a port of its own, behind the same `Authenticate` check as gRPC. Requests and responses carry an `HttpBody`, and `HttpRequestExt` tells a service about its client. It runs on its own, or on a slot through `add_server`, beside the slot's gRPC servers.
- **grpc-compio-otel records through nanometer.** Each slot counts calls in its own memory, without shared locks, and the slots are added up when metrics are collected. The observers take a `MeterProvider`, and `OtelSlots`, given to `Slots::observer`, reports each set's slot metrics labelled with its name (`grpc.slots`). Exporting is the app's choice: the old metrics endpoint is gone, and the `prometheus` feature now holds only `HistogramCollector`, which hands nanometer's histograms to a Prometheus registry. The histograms need an OpenTelemetry SDK with `MetricProducer`; Upgrading says how.
- **No more stuck hand-offs.** Calls handed between slots under load could deadlock two slots for good. A wake from another slot now never waits for the woken one: it goes on a list of grpc-compio's own, which the woken slot empties, and h2's wakes on servers that hand calls off take that path too. A wake made while a thread unwinds a panic no longer aborts the process.

<!-- override #226 [Breaking changes] -->
<!-- override #227 [Added and improved] -->
<!-- override #228 [Added and improved] -->
<!-- override #229 [Breaking changes] -->
<!-- override #230 [Added and improved] -->
<!-- override #231 [Breaking changes] -->
<!-- override #232 [Fixed] -->
<!-- override #233 [Fixed] -->
<!-- refs #226: a7e1a751 50665da2 4ee26a82 9f22834d 65c5a849 37eb095f 188d5d63 b67fb617 30cf9d39 47326053 92a77bb3 be6c731f fd5e3177 2c530fd5 24c20efb 7c079a47 2668e75c eefeca9d 252fdf6b 94a6026b d5332964 b83b409d 70802b32 59e3fd83 -->
<!-- refs #229: c5c82fdf -->
<!-- refs #231: ee3aa583 3e046d2a 51a396d8 c8ab8680 982c7070 26d781d9 e06242e6 ae65bdb8 82911e00 44ec3ef3 181004cb af319a0c 5f006999 4f608fd4 69123422 415664f2 -->
<!-- refs #232: e8369fc3 86025c6a -->
<!-- refs #233: 306b02f2 d0e37e25 -->

### Upgrading

- **`PerSlot` is now `Slots`.** The slots have a name, each `add_server` closure returns one server (it runs once on every slot), and the servers' slots are joined by themselves.

  ```rust
  // Before
  let server = PerSlot::new(4).serve(move |_slot| {
      [Server::builder().listen(addr).add_service(svc())]
  })?;
  server.join()?;

  // After
  let slots = Slots::new("api", 4)
      .add_server(move |_slot| Server::builder().listen(addr).add_service(svc()))
      .serve();
  slots.await?;
  ```

  | Before | After |
  |---|---|
  | `PerSlot::new(n).serve(f)`, `start(f).await` | `Slots::new(name, n).add_server(f).serve()`, then `ready().await` for the start's result |
  | a closure that returns `[server_a, server_b]` | one `add_server` for each |
  | `PerSlot::serve_with(f)`, for listeners of your own | an async `add_server` closure whose server has a `Server::listener` |
  | `PerSlot::slot_placement(SlotPlacement)` | `Slots::cpus(Cpus)`; `Slot::cpu(n)` |
  | `SlotPlacement::{Unpinned, Spread, Pack, Explicit(cpus)}` | `Cpus::{Any, Spread, Pack, List(cpus)}` |
  | `PerSlot::startup_timeout` | removed (see below) |
  | `PerSlotServer` | `SlotsHandle` (`SlotHandle` for a `Slot`) |
  | `PerSlotServer::join()`, `wait().await` | await the handle |
  | `PerSlotServer::shutdown`, `shutdown_with_grace`, `stats`, `local_addrs` | the same on the handle; `local_addrs` returns a `Vec` |
  | `PerSlotServer::local_addr()` | `local_addrs().first()` |
  | `PerSlotServer::cpus()` | `stats().slots()`, each with its `cpu`; on the slot, `SlotContext::cpu()` |
  | `PerSlotStats` | `SlotsStats` |
  | `routing::Slot`, passed to the closure | `server::SlotContext`, with the same `id()`, `count()` and `cpu()` |
  | `Slot::group(n)` and `Server::slot(&slot)`, for slots on threads of your own | removed: `Slots` runs the slots |
  | `server::Bridge` | `server::ServerBridge`; `Server::bridge` keeps its name |
  | `bind_http3_per_slot(addr, n)` | `Slots` with `Server::http3(true)`; `Server::http3_socket(socket)` for one socket of your own |
  | otel `OtelObserver::slot(&routing::Slot)` | `OtelObserver::slot(&SlotContext)` |
  | otel `OtelMetrics::per_slot(server.stats())` | `.observer(OtelSlots::new(&provider))` on `Slots` or `Slot` (one `OtelSlots`, cloned, for every set) |

  `server::Slot` is a new type: it starts one slot, and isn't what `routing::Slot` was.

- **A server is given its address before it serves.** `Router::serve*` had a method for each kind of listener. Now `Server` (or `Router`) has the address or listener, and two methods serve it on the caller's runtime:

  | Before | After |
  |---|---|
  | `router.serve(addr)` | `Server::builder().listen(addr)…serve()` |
  | `serve_with_shutdown(addr, signal)` | `listen(addr)…serve_with_shutdown(signal)` |
  | `serve_with_listener(listener, signal)` | `listener(listener)…serve_with_shutdown(signal)` |
  | `serve_with_incoming(stream)`, `serve_with_incoming_shutdown(stream, signal)` | `listener(Listener::from_incoming(stream))`, then `serve()` or `serve_with_shutdown(signal)` |
  | `serve_http3(addr)`, `serve_http3_with_shutdown(addr, signal)` | `listen(addr).http3_only(true)`, then as above |
  | `serve_http3_with_socket(socket, signal)` | `http3_socket(socket)…serve_with_shutdown(signal)` |
  | `serve_with_http3(addr)`, `serve_with_http3_and_shutdown(addr, signal)` | `listen(addr).http3(true)`, then as above |
  | `serve_with_http3_listeners(listener, socket, signal)` | `listener(listener).http3_socket(socket)…serve_with_shutdown(signal)` |

- **`Placement::resolve(&self, key)` is now `resolve(&self, key, req: &RouteRequest<'_>)`.** `req` is the call as the router saw it. The future still can't borrow from it: copy what it needs first. `lookup` is as it was.

- **What behaves differently:**
  - A slot that is slow to start is waited for, and named in a warning every 10 seconds. There is no start-up timeout, and no serving without it: put a limit on `ready()` if you want one, and drop the handle to give up.
  - The first slot that fails, while starting or serving, stops every slot, and the handle returns its error. Before, the others could serve on.
  - HTTP/3 without a TLS config on slots fails with `Error::Tls`, as it does without slots; it was `Error::Config`.
  - The handle must be awaited on a compio runtime, such as under `#[compio::main]`. There is no blocking `join`; on a plain thread, use `rt::block_on(slots)`.
  - Dropping the handle shuts the slots down gracefully, without waiting for them.
  - A shutdown stops the servers one after the other, in `add_server` order, each on every slot. `on_shutdown`, each server and the mailboxes get the grace in turn, so a shutdown takes up to (servers + 2) × grace.

- **Slot metrics name their set.** The five `grpc.server.slot.*` and `grpc.slot.info` metrics (`OtelSlots`, which replaces `OtelMetrics::per_slot`) and the call metrics of `OtelObserver::slot` carry `grpc.slots`, the set's name, next to `grpc.slot`: two sets of one process used to write the same series. Queries that group by `grpc_slot` alone now see one series per set; add `grpc_slots` to tell them apart, or sum over it. `SlotsStats::name()` and `SlotContext::slots_name()` give the name, and a `SlotsObserver` of your own (`Slots::observer`) is told each set as it starts.
- **grpc-compio-otel's call histograms need an SDK with `MetricProducer`.** The call metrics are now recorded through [nanometer](https://docs.rs/nanometer), per slot, without locks or allocation per call. Its counters export through the official SDK as before, but its histograms are exported only when the app registers `nanometer::Producer` with its reader, which needs the patched SDK (opentelemetry-rust#3802; the crate docs show the `[patch.crates-io]` lines). **With the official SDK alone, an app loses the call and attempt durations, the message sizes, A96's retry histograms, and the status of calls**, since A66 puts `grpc.status` on the histograms only. With Prometheus, register `HistogramCollector` (the new `prometheus` feature, which needs the patched SDK too) next to `opentelemetry-prometheus`, which reads no producer.
- **grpc-compio-otel needs Rust 1.99 and `opentelemetry` 0.33.1 exactly**, as nanometer does; the other crates stay on 1.95.
- **grpc-compio-otel takes the `MeterProvider`, not a `Meter`:** `OtelObserver::new(&provider)`, `OtelObserver::client(&provider, target)` and `OtelMetricsBuilder::build(&provider)`, with any provider (`&*opentelemetry::global::meter_provider()` for the global one). Give every observer of a process the same provider: nanometer's metrics are process-wide, and export through the provider that made them first.
- **The instrumentation scope changes:** every grpc-compio-otel metric is now in the scope `grpc-compio` (no version), whatever name the app gave its meter before. `opentelemetry-prometheus` puts the scope in the `otel_scope_name` label of every series (and `otel_scope_version` only when the scope has a version, so no longer): a dashboard or alert that matches the old `otel_scope_name` or `otel_scope_version` has to match `otel_scope_name="grpc-compio"` instead, or drop that matcher.
- **Durations use nanometer's latency buckets** (five per decade from 100 ns to 63 s), not A66's; sizes and retry counts keep A66's and A96's buckets. The metric names, units and labels don't change. Each observer keeps at most 1024 series per metric and the process at most 2000; calls past that are counted in a series labelled `otel.metric.overflow=true`.
- **grpc-compio-otel's `prometheus` feature is a different thing now.** What it held is gone: `MetricsEndpoint`, `MetricsQuery`, `MetricsReader`, `serve_metrics` and `AdminServer` are removed. The same name now turns on only `HistogramCollector`, off by default, and it needs the patched SDK (it enables nanometer's `sdk` feature; see above): an app that kept `features = ["prometheus"]` from 0.11 no longer compiles on the official SDK, with ``error[E0432]: unresolved import `opentelemetry_sdk::metrics::MetricProducer` `` (in nanometer's `src/producer.rs`), until it drops the feature or patches the SDK. The crate now only records, into the provider the app gives it; exporting is the app's choice. For Prometheus, use the official [`opentelemetry-prometheus`](https://docs.rs/opentelemetry-prometheus) exporter as the `SdkMeterProvider`'s reader, and serve its registry (`prometheus::TextEncoder`, content type `text/plain; version=0.0.4`) from a small `/metrics` HTTP service. The metric names follow the same OpenTelemetry-to-Prometheus rules. What the admin server did on top is up to the app now: `/live` and `/ready`, selecting families with `?name[]=`, and summing the per-slot series (`OtelObserver::slot`) unless `?per_slot=true`; sum them in the query instead (`sum without (grpc_slot)`).
- **HTTP/1.1 is served by hyper.** `accept_http1` (the `http1` feature) now runs on hyper's `server::conn::http1` (its `server` and `http1` features only) instead of grpc-compio's own HTTP/1.1 code; HTTP/2 stays on h2, and the API doesn't change. hyper's timers run on grpc-compio's runtime, so the simulator controls them. What changes on the wire:
  - an HTTP/1.0 client is answered with an `HTTP/1.0` status line, and without `connection: close` when the connection closes after the answer (RFC 9112 §9.3);
  - a request with both `transfer-encoding: chunked` and `content-length` is read as chunked and the connection closed after it, so nothing smuggled behind it is served (RFC 9112 §6.3); it was refused with 400;
  - a request in an HTTP version other than 1.0 or 1.1 is refused with 400 (was 505), and a transfer coding other than `chunked` with 400 (was 501);
  - a client that closes its side while its answer is still going out loses the answer, also when the answer was ready at once;
  - an adapter's 1xx answer goes out as 500, and the connection closes (a 1xx is never a final answer, RFC 9110 §15.2);
  - the answer to a `HEAD` that a call (not an adapter) answers has no `transfer-encoding` header (RFC 9110 §9.3.2);
  - `transfer-encoding: chunked` sent twice is taken (it was refused with 501), and `transfer-encoding: chunked, identity` is refused with 400 (was 501) (RFC 9112 §6.1);
  - a `transfer-encoding` on an HTTP/1.0 request is refused with 400; it was taken (RFC 9112 §6.1);
  - as before: bare-LF line ends are taken (RFC 9112 §2.2), and so are repeated equal `content-length` values (RFC 9110 §8.6); obs-fold and a space before a header's colon are refused with 400 (RFC 9112 §5.1, §5.2);
  - header order: `connection` comes before `content-length` and `transfer-encoding`, and chunk sizes are in upper-case hex.
- **HTTP/1.1 calls (grpc-web) are slot-routed** on a server with `route_by`: the router runs for them as for HTTP/2, and a call for another slot is relayed to its owner, whose response names it in `compio-owner-slot`. They ran on the accepting slot before, whatever their key. `Route::Bridge` refuses them `Unavailable`, as it does HTTP/3 calls.

### New in 0.12

- `Server::authenticate(check)`: an async check of who sends each call, before the call is routed or any of its body is read, so a refused caller costs no placement and no hand-off. It takes an `Authenticate`, which reads a `RequestHead` and adds the caller's identity to the call's extensions; the handler finds it there, also on another slot and across a `ServerBridge`. `FromInterceptor(i)` makes an existing interceptor one.
- `HttpServer` (feature `http1`): plain HTTP/1.1 services, such as `/metrics` or a status page, beside gRPC, on a port of its own. `add_service(path, service)` takes an `HttpService` (an async closure is one) at an exact path, or at a prefix ending in `/`; the longest match wins, and no match is 404. Its settings have `Server`'s names and defaults, `serve()` runs it alone, and `add_server` takes it on a slot as it takes a `Router`. `HttpBody` is the body both ways, and `HttpRequestExt` reads the client's address and certificates from a request. `authenticate` takes the same check as `Server::authenticate` and runs before the path is looked up; a refusal is answered 401 (with `WWW-Authenticate`), 403, 503 or 500, with an empty body.
- The [http-server skill](skills/http-server/SKILL.md#serving-metrics) shows `/metrics` on an `HttpServer`, with the official Prometheus exporter and `HistogramCollector`. Keep the meter provider alive while you serve: dropped, it shuts down, and the SDK's series leave the registry.
- `Server::route(router)`: a router without a placement, for one that answers `Here`, `Reject` or `Bridge`.
- `Route::ReadMessage`, with `RouteRequest::message()` and `message_missing()`: route a call by the key in its first request message. The read waits within the call's deadline, ends with a client reset or the server's shutdown, and starts only once the call filter, `Server::authenticate` and the authorization policy let the call through. A read for a call without a deadline waits at most the server's `handshake_timeout`, then is answered `Cancelled` and frees its place. Across a `ServerBridge`, what was read crosses with the call. On a `SlotAwareChannel`, `ReadMessage` means no key: the call takes the ordinary connection.
- `Service::request_settings()` and `server::RequestSettings`: the largest request message a service takes and the encodings it accepts, which the server checks a message read for a router against. Generated servers report their `max_decoding_message_size` and `accept_compressed` options, `InterceptedService` and `Layered` pass the inner service's on, and the default is `Grpc::new`'s (4 MiB, no compression). A service wrapper of your own should pass it on as well.
- A server joined by a `ServerBridge` needs no address: it then takes only the calls that cross to it.
- `Slots` runs under compio-sim as it is, on the simulated process's cores.

### Fixes in detail

- channelz: a call whose placement had to wait (`Placement::resolve`) counts on its connection's socket.
- Calls handed between slots (a `route_by` hop, or across a `Server::bridge`) could deadlock two slots for good under load: one spinning at 100% CPU, the other blocked. h2 wakes a connection's task while it holds the connection's lock, and compio queues at most 64 wakes from other threads by default; the waking slot spun on the full queue while the slot that had to empty it waited for the lock. grpc-compio's runtimes now queue up to 65,536 (1 MiB a runtime). `Slots` runs every slot on such a runtime.
- Wakes between slots no longer wait for the woken slot: a full compio wake queue can't stall or deadlock handed-off calls. A wake from another thread now goes on a list of grpc-compio's own, which the woken slot empties, and on a server that hands calls off (`route_by`, a bridge) h2 wakes its tasks that way too. The 65,536-wake queue stays as a backstop. Two more fixes: a handed call's waiting slot is now woken through the wake gate (#211), and a wake made while a thread unwinds a panic no longer aborts the process.
- server: an HTTP adapter's answer (`Adapt::Respond`) to a `HEAD` request is the head alone, on HTTP/1.0, 1.1, 2 and 3. It sent the body, which a kept-alive HTTP/1.1 client read as the next response and an HTTP/2 client reset as a protocol error. The head carries the length a `GET` would get: the body's, or the adapter's own `content-length` when it answers with an empty body. A call answering `HEAD` over HTTP/1.x sends its head alone too.
- server: an adapter's answer with a body says its `content-length` on every transport, and over HTTP/1.x is framed by it instead of chunked (or, on HTTP/1.0, instead of closing the connection): an HTTP/1.0 client that asked for keep-alive keeps the connection, and is told so with `connection: keep-alive`. Bodies that stream stay chunked.
- server: over HTTP/1.x, 204 and 304 responses carry neither a length nor a body; they had `content-length: 0`. This includes grpc-web's CORS preflight answer (204).
- server: over HTTP/1.1, the rest of a request body the call didn't read is read past only while it keeps coming (a piece within the handshake timeout) and until the server shuts down; a client trickling it in kept the connection, and held a shutdown.

### Dependency notes

- deps: hyper 1.13 (its `server` and `http1` features only) and http-body 1, with grpc-compio's `http1` feature, which no longer uses httparse.

- deps: compio-sim (and compio-sim-buggify) 0.4.12, for simulated builds (`--cfg compio_sim`) only; compio-dst stays 0.19.2-dst.5. Simulated sockets and files now behave as Linux does for:
  - TCP self-connect and simultaneous open;
  - closing both ways, and TIME_WAIT;
  - shutdown before connect;
  - af_unix sockets;
  - a write that used to hang, which now fails with EPIPE;
  - a datagram receive or Unix accept, which now ends when its socket shuts down reading;
  - a TCP connect still in its handshake, which shutdown now aborts (ECONNRESET);
  - a late SYN-ACK, which no longer completes a later connect;
  - `fcntl` (`F_GETFL`/`F_SETFL`), `posix_fadvise` and `flock` on sockets and files;
  - a TCP read of zero bytes, which returns 0 at once instead of waiting.

  Seeds that touch these paths can replay differently than on 0.4.8.

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.12.0; edits between the markers are overwritten -->

### Breaking changes

- Slots: one API to run servers on many slots (replaces PerSlot) (#226; a7e1a751, 50665da2, 4ee26a82, 9f22834d, 65c5a849, 37eb095f, 188d5d63, b67fb617, 30cf9d39, 47326053, 92a77bb3, be6c731f, fd5e3177, 2c530fd5, 24c20efb, 7c079a47, 2668e75c, eefeca9d, 252fdf6b, 94a6026b, d5332964, b83b409d, 70802b32, 59e3fd83, b901650a)
- Serve HTTP/1.1 with hyper (#229; afb54539, b0386064, f387b92b, 3ecbfd45, 98846de8, 12dafbac, 3c39bab9, 4a7de66f, 1e0c6b5c, 803f2b38, 460f54d0, 2e54ed67, 99d7caa2, 23084e5a, b9218cee, 15919a0f, 1090800d, c5c82fdf, 20d36770, 028b34b2)
- grpc-compio-otel: record through nanometer, take a MeterProvider, slot metrics on the builder (#231; ee3aa583, 3e046d2a, 51a396d8, c8ab8680, 982c7070, 26d781d9, e06242e6, ae65bdb8, 82911e00, 44ec3ef3, 181004cb, af319a0c, 5f006999, 4f608fd4, 69123422, 415664f2)

### Fixed

- Slot metrics of two sets in one process write the same series (#232; e8369fc3, 86025c6a)
- Wakes between slots can wait for room in compio's queue and deadlock two slots (#233; 306b02f2, d0e37e25, d81dec7a, 3d2292ec, 54efa9ce, 6ab86bde, 7b80b22e, 111c441f)

### Added and improved

- An async authentication check before routing (#227; de9b12a8, 8fc561db, bdb35071, 29463339)
- Route a call by its first request message (#228; 39b798a2, ab3f7d0c, 98759450, c86551c1, e9dad020, 898a5cf2, d98c749f, d507cd86, 0a20f027, 5e44bad1, c01dcc4e, 5f78ccae, 3c74f3f5, 6ca2c819, 95270f6d, a430cf84, 2e98adbb, 6336309e, 6e3c8f74, 0838ce1b, 5e6cc17e, 5cf184df, 9158c363, 1a6a9959, 4e009fd6, 6b04ca1c, 1131523e, 392a8579, fa166663, f45e18fa, febce173, 846f54e8, b8c40397, 40040a42, 5107760e, dec1f5d5)
- HttpServer: plain HTTP services next to gRPC on slots (#230; 0edca500, ec715017, 471e3688, 5cf35817, 8cad3e34, c5e2d8a6, c61301f3, c384f972, dab58927, 582f1c74, 618eb4a2, b2718140, ce2b33e5, 6068c7ea)

### Documentation

- docs: AGENTS.md points at CHANGELOG.md (9b6bfab3)
- docs: README's install snippet names 0.11 (99c71151)
- docs: the skills' dependency snippets name 0.11 (d07469b9)
- docs: the 0.12.0 CHANGELOG Highlights and notes (289f944c)

### Dependencies

- deps: compio-sim 0.4.12 (291721e6)

### Other

- version: main moves to 0.12.0 (743f9e70)
- benches: regress.sh can drive both servers with one client (033b02bd)
- benches: just bench-versions compares two git refs (b710b43b)
- just: features-lint covers http1 without http3, with and without tls (4765a070)
- ci: the msrv job lints http1 without http3 (214c7ff2)
- metrics: TestRecorder::sum's docs say what it adds (c434d82f)
- ci: the msrv job installs clippy (c42616f4)
- ci: clippy for the toolchain RUSTUP_TOOLCHAIN picks (ce833e01)

<!-- END GENERATED -->

## [0.11.1] - 2026-12-22

### Highlights

A patch release that removes `server::BridgePeer`, added in 0.11.0 the same day: a bridged call is told apart by `req.local_addr()`. It also makes the fuzz targets build again under `--cfg fuzzing`, and fixes a flaky test. Nothing else changes.

<!-- override #225 [Breaking changes]: `server::BridgePeer` is removed; a bridged call is recognised by `req.local_addr()` -->

### Upgrading

- **`server::BridgePeer` is removed** (#225). This is a deliberate break in a patch release: the bridge shipped in 0.11.0 the same day. A call that crosses a bridge keeps the connection it arrived on, so on the server at the other end `req.local_addr()` is the port it was called on, and `req.remote_addr()` is the client that called it. To tell bridged calls apart in authorization, check `local_addr()` against the server's own port. `Bridge::label` stays, and only names the bridge in log lines and error messages.

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.11.1; edits between the markers are overwritten -->

### Breaking changes

- `server::BridgePeer` is removed; a bridged call is recognised by `req.local_addr()` (#225; c124ee24, 083ac48d, fe22b55f)

### Testing

- tests: per_slot_runtime_outlives_the_slots_wake checks only runs it tests (0d331067)

### Other

- fuzz: the fuzz targets build again (a3a048da)

<!-- END GENERATED -->

## [0.11.0] - 2026-12-22

### Highlights

grpc-compio 0.11 rebuilds thread-per-core serving around slots, and makes starting and stopping a server on many slots dependable. It changes the routing and per-slot serving APIs; Upgrading has every change.

- **Slots replace cores.** What 0.10 called a core, a numbered single-threaded owner in a group, is now a slot: `Slot`, `PerSlot`, `Server::slot`, `SlotAwareChannel`, the `grpc_server_slot_*` metrics and `CONNECT slot-K` steering. Pinning to CPUs now goes through compio.
- **Several servers per slot (lanes).** `PerSlot` runs a list of servers on every slot, each on its own port. A call handed between slots, or a steered connection, stays on the port it came in on, so a slot can serve a public and an internal port that share its state without locks.
- **A bridge for control calls.** `Server::bridge` and `Route::Bridge` join two servers in one process. Control calls that still arrive on the data port move, unread and with no network hop, to a control server on a slot of its own.
- **`Router::route(&RouteRequest)`.** Routers and `SlotAwareChannel::route_by` closures read the call's service, path, authority and metadata from one request type, which later versions can extend without breaking them.
- **No stuck start-ups or shutdowns.** A slot stuck at start-up is given up on after `PerSlot::startup_timeout` instead of hanging the start. A slot that panics, or a server that can't serve, fails the start at once. A factory still running at shutdown no longer hangs `join`, and a stopping server waits for, then cancels, the calls other slots handed it.

### Upgrading

- **Core is now slot.** A grpc-compio "core" was a numbered single-threaded owner in a group, and was a CPU core only when pinned, so every name for it now says slot. Rename these in your code, dashboards and alerts:

  | Before | After |
  |---|---|
  | `routing::Core`, `CoreId`, `Core::group(n)` | `routing::Slot`, `SlotId`, `Slot::group(n)` |
  | `routing::Lookup::Core` | `routing::Lookup::Slot` |
  | `server::PerCore`, `PerCoreServer`, `PerCoreStats`, `CoreStats` | `server::PerSlot`, `PerSlotServer`, `PerSlotStats`, `SlotStats` |
  | `PerCore::cpu_placement`, `CpuPlacement` | `PerSlot::slot_placement`, `SlotPlacement` (same variants) |
  | `PerCoreStats::cores()`, `CoreStats::core` | `PerSlotStats::slots()`, `SlotStats::slot` |
  | `Server::core(&core)` | `Server::slot(&slot)` |
  | `bind_http3_per_core` | `bind_http3_per_slot` |
  | `client::CoreAwareChannel`, `cached_core` | `client::SlotAwareChannel`, `cached_slot` |
  | otel `OtelMetrics::per_core`, `MetricsQuery::per_core`, `OtelObserver::core` | `per_slot`, `per_slot`, `slot` |
  | metrics `grpc_server_core_*`, `grpc_core_info{grpc_core, cpu}` | `grpc_server_slot_*`, `grpc_slot_info{grpc_slot, cpu}` |
  | steering `CONNECT core-K`, `X-Core-Id` | `CONNECT slot-K`, `X-Slot-Id` |

  Clients and servers on both sides of a steered connection must be on the same version.

- **Pinning goes through compio** (`RuntimeBuilder::thread_affinity`). On Linux a slot that doesn't end up on exactly its CPU still fails to start; off Linux, `SlotPlacement` other than `Unpinned` is now best effort instead of `Error::Config`.

- **`SlotAwareChannel` matches tonic's `Channel`, plus what slots need.** `ready`, `state` and `wait_for_state_change` are removed: the first call connects, and they only ever reported the ordinary connection. Use `Channel` if you need connectivity state. `hint_capacity(n)` becomes `hint_memory(bytes)`: each remembered key counts as 128 bytes, so `hint_capacity(n)` is about `hint_memory(n * 128)`, and the default stays 65,536 keys (8 MiB). `cached_slot` is no longer public API.

- **`Router::route(&self, path, metadata)` is now `Router::route(&self, req: &RouteRequest)`** (#222), on both the server and `SlotAwareChannel::route_by`. Write closures as `|req: &RouteRequest|`, reading `req.service()`, `req.path()`, `req.authority()` and `req.metadata()`. `service()` is `""` when the path isn't `/service/method`. `RouteRequest` is non-exhaustive, so later versions can add inputs without breaking routers.

- **`PerSlot` serves several servers per slot, one per port** (#219). `PerSlot::serve(addr, |slot| router)` becomes `PerSlot::serve(move |slot| [Server::builder().listen(addr)…])`: the closure returns the slot's servers, each with its own `Server::listen` address, and `PerSlot` sets each server's slot itself. `PerSlot::start(addr, f)` becomes `PerSlot::start(f)`, the same shape. Under compio-sim, use `start`; `serve` returns `Error::Config` there.
  - `PerSlot::serve_http3(addr, f)` is removed: call `.http3(true)` (with a `tls_config`) on the server, inside `serve` or `start`.
  - `PerSlotServer::local_addrs()` lists each server's bound address in the closure's order; `local_addr()` returns the first.
  - These are `Error::Config` before anything serves: a server given a different slot with `Server::slot`, a server without `listen`, the same port twice on one slot (even on different IPs), and slots that return different addresses.

### New in 0.11

- `SlotAwareChannel::to_slot(SlotId)`: a copy of the channel whose calls all go to one slot, so generated clients can target a slot.
- Slot lanes: several servers can serve as one slot, one per port (#219). A call handed between slots, or a connection steered with `CONNECT slot-K`, stays on the port it arrived on, and gets `UNAVAILABLE` if the target slot doesn't serve that port. Slots that each run a single server hand off across ports as before. The server skill shows how to run the control plane as its own `PerSlot` group, on CPUs disjoint from the data group's.
- `Server::listen(SocketAddr)`, `Server::http3(bool)` and `PerSlot::startup_timeout(Duration)` (default 30 s). If slot 0 isn't ready in time, the start fails. Another slot that isn't ready is given up on: it gets no sockets, its inbox is closed, it's left out of `join`, and the other slots serve.
- A bridge between two servers in one process (#224): `server::Bridge` (`Bridge::new()`, `.label(..)`), `Server::bridge(&Bridge)` and `Route::Bridge`. It joins, for example, a data port served on many slots to a control port on a slot of its own, so old clients that still send control calls to the data port keep working with no network hop. A call the router sends to `Route::Bridge` crosses, unread, to the server at the other end, whose own router routes it. A call that crossed carries a `server::BridgePeer` request extension, and its response names no owner slot. Until the other end's first server starts, a call waits at most 1 s (never past its deadline or the server's shutdown). After that, or once the other end has stopped, it fails `Unavailable`, as do HTTP/3 calls and calls routed to cross a second time. Stop the data end before the control end.

### Fixes in detail

- rt: a server core's wake can no longer race a runtime that's shutting down, for runtimes grpc-compio starts (`rt::block_on`, `rt::test` and the server's cores): the runtime waits for the wakes other threads are making before it goes (#217). Runtimes an application builds itself still have the race until compio's fix ships (#211).
- server: a `PerSlot::serve_with` factory still running at shutdown no longer makes `join` hang (#220).
- server: a slot stuck at start-up no longer makes `PerSlot::serve` hang. A slot whose servers have all stopped takes hand-offs again once it serves again. `HandlerPanics::Propagate` stops the whole slot, every server on it.
- server: `PerSlot` start-up fails fast and never reports a dead server as started (#223).
  - A server that fails as it would start serving, such as HTTP/3 with a TLS config QUIC refuses (no TLS 1.3), now fails the start. Before, the start returned `Ok` with that server dead.
  - A slot that panics as it starts, in the closure for example, fails the start at once rather than after `startup_timeout`.
  - The start waits on every slot at once, so one slot's config error fails it immediately rather than waiting behind a slot that is still starting.
  - Serving one slot's servers on two threads is `Error::Config`, since every server of a slot runs on the slot's thread, which takes its hand-offs.
  - When one of a slot's servers stops with an error, it's logged with its slot while the others serve on.
- server: a stopping server now also waits for the calls other slots handed it, and its shutdown grace cancels them (#224). Before, a server with no connections left could return while those calls still ran, and the slot that accepted them waited for them forever.

### Dependency notes

- deps: compio-dst 0.19.2-dst.5 and compio-sim 0.4.8, for simulated builds (`--cfg compio_sim`) only. Real builds still use compio 0.19.2, so the executor and accept fixes in dst.5 (#211, #28) don't reach them yet. compio-sim 0.4.4 to 0.4.8 add about twenty-five simulator fixes, many found by comparing the simulator with the kernel (sockets, UDP, paths). Paths now follow symlinks before `..` as Linux does, so a pinned seed that opens a path with `..` after a symlink may replay differently than on 0.4.3. 0.4.7 and 0.4.8 also change connects to unspecified addresses, ports released after failed or reset connections, and several UDP paths, so seeds using those can replay differently too.

<!-- override #219 [Breaking changes]: `PerSlot` serves several servers per slot, one per port (slot lanes); `serve` and `start` take a closure that returns each slot's servers -->
<!-- override #222 [Breaking changes]: `Router::route` takes `&RouteRequest` (service, path, authority, metadata) -->
<!-- override #220: `PerSlot::serve_with`: a factory still running at shutdown no longer makes `join` hang -->
<!-- override #223 [Fixed]: `PerSlot` start-up fails fast and never reports a dead server as started -->
<!-- override #224 [Added and improved]: a bridge between two servers in one process (`Server::bridge`, `Route::Bridge`); a stopping server waits for the calls handed to it -->
<!-- override #213 [Testing]: hang guards no longer fire under full-binary ThreadSanitizer load -->
<!-- override #221 [Testing]: layout-check.sh passes again, and runs in CI and `just check` -->
<!-- override #218: the public API test names every public item, and its --api check runs in CI -->

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.11.0; edits between the markers are overwritten -->

### Breaking changes

- `PerSlot` serves several servers per slot, one per port (slot lanes); `serve` and `start` take a closure that returns each slot's servers (#219; 53b5d87f, 050029e5, 44297c43, 4fec81b4)
- `Router::route` takes `&RouteRequest` (service, path, authority, metadata) (#222; 1bb36080)

### Fixed

- `PerSlot::serve_with`: a factory still running at shutdown no longer makes `join` hang (#220; 44297c43)
- `PerSlot` start-up fails fast and never reports a dead server as started (#223; 4a75b094, 0277c3cf, cce1cbe0, 4ef90bef, ae5db25b)

### Added and improved

- a bridge between two servers in one process (`Server::bridge`, `Route::Bridge`); a stopping server waits for the calls handed to it (#224; 395c02eb, 5cf3ec6c)

### Documentation

- docs: the compio-dst dst.5 bump only changes simulated builds (f1f258d8)
- docs: the 0.11.0 CHANGELOG's Upgrading table for core → slot (b70ec085)
- docs: the 0.11.0 Upgrading note for the trimmed SlotAwareChannel (af0d200f)
- docs: the 0.11.0 Upgrading note for Router::route(&RouteRequest) (6b4bb91f)
- docs: the 0.11.0 CHANGELOG notes for slot lanes (4ae91ee4)
- docs: the 0.11.0 CHANGELOG notes for PerSlot start-up fixes (e63a00f4)
- docs: the 0.11.0 CHANGELOG notes for the bridge (c3bd9c09)

### Testing

- hang guards no longer fire under full-binary ThreadSanitizer load (#213)
- the public API test names every public item, and its --api check runs in CI (#218; 1547b8b4, 533928b2)
- layout-check.sh passes again, and runs in CI and `just check` (#221; 4e3510e0, c13f1720, 71ed408c, 90b7780d)
- tests: name bind_http3_per_slot in the public API test (8f740b88)

### Dependencies

- deps: compio-sim 0.4.4 (3a0e15c8)
- deps: compio-dst 0.19.2-dst.5 and compio-sim 0.4.6 (d5a1ba76)
- deps: compio-sim 0.4.8 (d91192a8)

### Other

- ci: give the sanitizers llvm-symbolizer (c77efc3d)
- health: step the concurrent watch test one change at a time (5f745330)
- google tests: log why the fake server closes a connection unanswered (722fc5b7)
- rt: wait out cross-thread wakes before a runtime is dropped (c3bff28d)
- server: pin per-core threads through compio's thread_affinity (f4d55f67)
- rename every core-related name to slot (e67a52e7)
- server: close a slot's inbox as soon as its server stops serving it (c1e6e89c)
- client: SlotAwareChannel::to_slot sends calls to one named slot (dc3a830e)
- routing: test and document moving a key between slots with Placement (8e3e7bd1)
- client: trim SlotAwareChannel to tonic's shape plus what slots need (6a3c3025)

<!-- END GENERATED -->

## [0.10.0] - 2026-12-21

### Highlights

grpc-compio 0.10 is a short release focused on thread-per-core serving and correctness. Bug fixes for 0.10.x come as patch releases from the `release/0.10` branch, while `main` moves on to 0.11.

- **Per-core serving:** a `PerCore` builder replaces the `serve_per_core*` functions and adds CPU placement (`CpuPlacement::{Unpinned, Spread, Pack, Explicit}`, unpinned by default) that respects the process's allowed CPUs and the machine's topology. `PerCoreServer::cpus()` and `Core::cpu()` report where each core runs.
- **Metrics:** per-core gauges, an opt-in core label, `grpc_core_info{grpc_core,cpu}` and scrape-time totals; grpc-compio-otel adds an admin server with `/metrics`, `/live` and `/ready`.
- **Correctness:** `content-length` in response metadata no longer resets the stream, per-core serving on port 0 can't lose its port between binds, pick_first cancels the other endpoints' attempts once one connects (gRFC A61), and DNS skips TXT and grpclb lookups for localhost and IP literals (A10).
- **Performance:** large messages are read 8 KiB at a time, about 12 `io_uring_enter` calls per 64 KiB unary call.
- **Testing:** the flaky tests found under parallel load are fixed, and Miri, AddressSanitizer and ThreadSanitizer pass nightly; the remaining sanitizer findings (#211, #212, #213) are tracked for 0.11.

### Upgrading

- **Custom load-balancing policies** (#157): `lb::Output` is `#[non_exhaustive]`: make one with `Output::default()` (as before) instead of a struct literal. Its new `cancel` field and `Output::cancel(id)` stop an endpoint's connection attempt in flight; `Output::absorb` moves a child's cancels too. pick_first now uses it: once one endpoint connects, the others' attempts stop (gRFC A61), as gRPC C++ does.

- **channelz** (#201): the deprecated `channelz::TRACE_EVENTS` is gone. Traces are capped by memory; see `channelz::DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE`.

- **Per-core serving** (#197): a `PerCore` builder replaces the per-core functions, which are removed, and adds CPU placement (`PerCore::new(n).cpu_placement(CpuPlacement::Spread)`; unpinned by default). Zero cores are now `Error::Config` instead of a panic.

  | Removed | Replacement |
  |---|---|
  | `serve_per_core(n, addr, f)` | `PerCore::new(n).serve(addr, f)` |
  | `serve_per_core_http3(n, addr, f)` | `PerCore::new(n).serve_http3(addr, f)` |
  | `serve_per_core_with(n, f)` | `PerCore::new(n).serve_with(f)` |
  | `PerCoreServer::start(n, addr, f).await` | `PerCore::new(n).start(addr, f).await` |

<!-- override #157 [Breaking changes] -->
<!-- override #197 [Breaking changes]: Per-core serving: a `PerCore` builder with CPU placement (`CpuPlacement`: Unpinned, Spread, Pack, Explicit) replaces the `serve_per_core*` functions -->
<!-- override #201 [Breaking changes] -->
<!-- override #198 [Added and improved]: grpc-compio-otel: an admin server with /metrics, /live and /ready -->
<!-- override #199 [Added and improved] -->
<!-- override #204 [Dependencies]: compio-sim 0.4.2, then 0.4.3, on compio-dst 0.19.2-dst.4: about 40 simulator fixes. A pinned seed may replay differently than on 0.4.0; 0.4.3 also raises the default UDP and Unix buffers to 212992, like Linux -->

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.10.0; edits between the markers are overwritten -->

### Breaking changes

- pick_first: drop the other endpoints' in-flight connection attempts once one connects (gRFC A61) (#157; 10aca9f0)
- Per-core serving: a `PerCore` builder with CPU placement (`CpuPlacement`: Unpinned, Spread, Pack, Explicit) replaces the `serve_per_core*` functions (#197; b3e82a32)
- channelz: remove the deprecated TRACE_EVENTS (#201; 31cef582)

### Fixed

- server: per-core serving on port 0 can lose its port between the cores' binds (#195; d88fa0b3)
- server: content-length in a handler's response metadata is sent on and the client resets the stream (#200; aed20fcc)
- client: a channel stays Ready after the server's GOAWAY while a call is in flight (#205; 3e8cd151)
- channelz: a transparent retry's reopened stream isn't counted in the socket's streams_started (#206; cff28cd5)

### Added and improved

- DNS: skip TXT service config and grpclb lookups for localhost and IP literals (gRFC A10) (#158)
- grpc-compio-otel: an admin server with /metrics, /live and /ready (#198; 18ceb2a1)
- Per-core metrics: per-core gauges, opt-in core label, grpc_core_info, scrape-time totals (#199; c3bfe765)
- Large messages take one read per 8 KiB (~12 io_uring_enter per 64 KiB unary call) (#203; 6cb896f3)

### Testing

- tests: relayed calls that end Trailers-Only or lose their window (#184; 65eabf4c)
- tests: client paths the coverage gate marks untested (#185; 28abcb99, b59cd2ea)
- flaky: timeout::the_first_attempt_sends_the_time_left_after_connecting answered by another test's server (#188; 7a981550)
- flaky: client::dialing::failed_dials_back_off misses its 700 ms window under heavy load (#190; 8849fb5c)
- flaky: HTTP/3 transport tests under parallel load (#191; 4eaf1252)
- flaky: server integration tests under parallel load (#192; 53e5bf22)
- File-size budget: split the allowlisted files once the 0.10 branches land (#193; f5d90b99, e38d2cb7, 19d6d8d8, 0fe493e0, 96c9931d)
- tests: redirect placement test hangs when its second server claims core 1 before the cluster's own server does (#196; eae34189)
- Miri: codec streaming tests start a compio runtime, which Miri can't run (#207; 9bc7e93f)
- Nightly sanitizers: failing tests since 2026-12-20 (triage flakes vs races) (#208; 6f7dc616, 4ff74433, c45c09ff, d9433d3d)
- tests: a scripted DNS server listens for TCP on a port of its own (14027191)
- tests: observers see a call's authority, telemetry label and span; sends after the end fail (f58883a7)
- tests: aws_failures says which error each case got (5bf43f1c)

### Dependencies

- compio-sim 0.4.2, then 0.4.3, on compio-dst 0.19.2-dst.4: about 40 simulator fixes. A pinned seed may replay differently than on 0.4.0; 0.4.3 also raises the default UDP and Unix buffers to 212992, like Linux (#204; b2180712)
- deps: compio-sim 0.4.3 (467532e5)

### Other

- Replace unconditional #[allow(dead_code)] in library code (#202; e90a4c8b)

<!-- END GENERATED -->

## [0.9.0] - 2026-12-21

### Highlights

grpc-compio 0.9 closes the gaps with gRPC C++ and tonic: new companion crates, the C++ settings tonic users and C++ users reach for, and observability that follows the gRFCs. Bug fixes for 0.9.x come as patch releases from the `release/0.9` branch, while `main` moves on to 0.10.

- **New crates:** grpc-compio-types (typed rich error details, as tonic-types), grpc-compio-web (grpc-web and HTTP/1.1 for browsers, without a proxy), grpc-compio-google (Google credentials: application default, service account, Compute Engine, STS and external account with workload and workforce identity federation, and regional access boundaries), grpc-compio-alts (ALTS) and grpc-compio-grpclb (grpclb with balancers from DNS SRV records).
- **Security:** the aws-lc-rs TLS provider (`tls-aws-lc`) with post-quantum key exchange (gRFC A120), certificate revocation lists and SPIFFE bundle maps (A69, A87), per-call credentials, xDS control planes over TLS (A65), SNI and SAN validation for xDS (A101), authorization audit logging (A59), and transport handshakers other than TLS.
- **Observability:** OpenTelemetry tracing (A72) with propagation and a cross-language interop test; call and binary logs as `tracing` events; subchannel, outlier detection, TLS and TCP metrics (A94, A91, A118, A80); non-per-call metrics (A79), custom labels (A108) and labels from the pick (A66).
- **Client and server settings from gRPC C++ and tonic:** graceful shutdown with a deadline, deadline and cancellation propagation, client source address, Happy Eyeballs delay, client concurrency and rate limits, per-call compression and levels, TCP user timeout (A18), HTTP/2 rapid-reset limits, keep-alive PING limits, user agent suffix, `:scheme` override, host-scoped services, Unix peer credentials, abstract Unix sockets and vsock, and DNS names looked up as gRPC C++ does on c-ares (search list, `ndots`, the hosts file).
- **xDS:** data error handling (A88), HTTP CONNECT (A86), the composite filter (A103), the GCP authentication filter (A83), weighted shuffling for pick_first (A113), WRR utilization from named metrics (A114), ORCA metrics in load reports as each cluster asks (A85), GrpcService validation (A102) and admin services with CSDS.
- **HTTP/3 and io_uring:** 0-RTT for safe calls, connection migration, QUIC idle timeout and congestion control; zero-copy sends and less memory per idle connection.
- **For tonic users:** a [migration guide](skills/migrating-from-tonic/SKILL.md) with complete examples, `server::Routes`, and `use_rc_self` for `use_arc_self`.
- **Simulation:** a gRPC simulation layer over compio-sim (clusters of nodes, RPC and transport fault sites, virtual-time checks, linearizability histories and stress workloads) for simulated tests.
- **Project:** cargo-semver-checks, cargo-deny and cargo-audit, and a docs.rs build run in CI; every library crate is held to 100% line and 97% region coverage in CI; end-to-end scenarios and chaos workloads run on compio-sim; h2spec --strict runs in CI; this changelog is drafted from the milestone; and [STABILITY.md](STABILITY.md) sets out the road to 1.0.

### Upgrading

Most code builds unchanged. The changes that need edits:

- **xDS watchers** (#79): `WatchUpdate::DoesNotExist` is gone. A missing resource is `WatchUpdate::Error` with `Code::NotFound`, and `WatchUpdate::AmbientError` reports an error while the resource stays in use.
- **Call logs and binary logs** (#117): `CallLog::new(config)` and `BinaryLog::new(filter)` take no sink. Entries are `tracing` events: install a subscriber (`tracing_subscriber::fmt().json()`, `tracing-appender`, or `opentelemetry-appender-tracing`) instead of a `Sink`.
- **Load balancing** (#87, #43): `lb::Update` is `#[non_exhaustive]`, so build it with `Update::new(endpoints, config)`. `DnsResolver` is a `NameResolver`. `LoadReport` is `Clone`, no longer `Copy`.
- **Metrics** (#43): `metrics::registry()` returns a `Vec`; the xDS client gauges are callback gauges; `grpc.lb.wrr.*` metrics have a second optional label.
- **New enum variants** (#69, #89): `Resolution` (`UnixAbstract`, `Vsock`) and `AuthType` (`Alts`) are `#[non_exhaustive]`, so a `match` on them needs a wildcard arm.
- **TLS and a handshaker together** (#89): setting both on one endpoint or server is now `Error::Config`.
- **compio-sim 0.4:** crates that test under `--cfg compio_sim` move to compio-sim 0.4 (compio-dst `=0.19.2-dst.3`). A pinned seed may replay differently from 0.3. The compio-sim-only test helpers (`rt::TcpListener::bind_reusable` and the hidden compio-socket serve methods) are gone: bind a std or socket2 socket and use `Listener::bind` (#41).
- **xDS load stats** (#130): `LocalityStats` and `ClusterStats` gain the ORCA metric fields and are no longer `Eq`.
- **Behavior that follows gRPC C++ now:** servers set `TCP_USER_TIMEOUT` while keep-alive is on (#34), client keep-alive stops after two PINGs without data (#90), channelz traces are capped at 4096 bytes (#94), HTTP/2 errors without a mapping of their own are `INTERNAL` (#145), malformed requests are answered after a random pause of 100 ms to 1 s (#148), `dns://<server>/host` targets use the system's search list, `ndots` and hosts file (#128), and HTTP/3 calls see the client's current address after a migration (#105). With xDS: no SNI when the cluster gives none (#81), `tls` listed before `insecure` in a bootstrap now wins (#44), `stdout_logger` audit loggers run (#38), and load reports carry only the ORCA metrics a cluster names in `lrs_report_endpoint_metrics` (#130; `GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false` restores the old behavior). Two servers on one `Core` fail with `Error::Config` (#25).

The [v0.9.0 release](https://github.com/mattisonchao/grpc-compio/releases/tag/v0.9.0) gives each change in full, with before and after.

<!-- BEGIN GENERATED by scripts/release/notes.sh 0.9.0; edits between the markers are overwritten -->

### Fixed

- Channel ignores methodConfig from a resolver's service config (#131; 3884e4cd)
- rls: in-flight lookups are evicted from a full cache, so concurrent lookups thrash (#140; 2c6b59b2)
- Client maps :status when a non-200 HEADERS that isn't end-of-stream carries grpc-status (#144; 0ea23294)
- From<h2::Error> maps unlisted reasons to INTERNAL, as in gRPC C++ (#145; 1cebe84a)
- h2spec --strict: 5 stream-error cases fail against the server (#148; cefdc25e)
- client: HTTP/3 to a name whose first address is unreachable never tries the next one (#154; 64e72130)
- HTTP/3 server: a RESET_STREAM queued behind unread data may go unseen while the handler is stalled (#165; 62b65190)
- Channel: a resolver update that changes only the service config or config selector never reaches calls (#168; 5dd0aa58)
- sim-e2e: chaos KV scenarios fall below the progress floor on seeds 239 and 985 (#172; bd15313e)
- HTTP/3 0-RTT with tls-aws-lc: a reconnect from the same client address stalls the server's h3 setup (#175; bd703619)
- Client: CoreAwareChannel::shutdown closes steered channels in HashMap order (nondeterministic) (#176; c14f729f)
- server: HTTP/3 on port 0 fails with AddrInUse when the TCP port's UDP twin is taken (#194; 50250965)
- fix: a failed reconnect leaves a draining connection's calls running (d0970967)
- fix: the socket and tx_zerocopy accessors exist on compio-sim too (428c3ea1)
- fix: a burst of small messages no longer closes the h2 connection (7599d97c)
- fix: a graceful stop no longer waits on connections that never handshook (f5112b7f)
- fix: HTTP/1 sniffing no longer lingers on a connection it never served (1b762da5)
- fix: a client that sent only the preface no longer holds a graceful stop (cff600b3)

### Added and improved

- Client observers and binary logs: the peer address after the pick (#23; 1361f7de)
- Steered calls: no metadata clone for the fallback (#24; d8c82b56)
- Two servers sharing one Core: fail with Config or support it (#25; c3ca0df5)
- Interop: grpc-go, grpc-java and grpc-js clients against a steered server (#26; ef472b4b)
- compio-sim: test HTTP/3 steering once the reuseport program is simulated (#27; d09c70d9, b7a3e3b7)
- File-size budget for source files (pending decision) (#29; 954bc71b, a440c024, 667d1996, 9e313fd4, 0a4a3be4, 2d74c05f, 5b7ef656, 0853525a, 4d44bde6, c4205e53, 6d6f8369, 1cd664f6, 5e06061a, 9be283a9, a6c7867a, 26b97fb4, 5f31cc60, 351a0c3e, 50e9b68f, 45679037, d018f446, 0827b38b, 8decf458, de53db5e, 459b86d6, 27d81c0c, 1496f5c1, 991a623b, b8c78656, 5fab6758, 8f4d4851, 7155b61c, 7904cdb8, 78b5f88a, 2d113f5c, 1edb665c, 86a739de, 49d4105f, 48fbdabc, e6cbfeb1, 06f71617, f657186e, 1294bb5a, 36073829, 601f52be)
- Graceful shutdown with a deadline: cancel calls still running (#30; 14a0718b)
- Typed rich error details (google.rpc.Status) (#31; 559e6faa, 7b914dc8)
- TLS: an aws-lc-rs provider (FIPS, post-quantum key exchange) (#32; bbf56f74)
- Propagate the deadline and cancellation from a server call to child calls (#33; 94c128b7)
- TCP user timeout (gRFC A18) (#34; fe253bf1, 17cc43ee, abdf85e3)
- Endpoint::local_address: choose the client's source address (#35; 68b18c06)
- Per-call credentials (#36; 1e8f102e)
- HTTP/2 rapid-reset limits on server and client (#37; d8cc2886)
- Authorization audit logging (gRFC A59) (#38; 702eea10, 349f37d4, f675f8cc)
- Distributed tracing: A72 spans in tracing, propagation and OTel bridge in grpc-compio-otel (#42; b3f1e35c, f47afbf5)
- Remaining metrics: A94, A91, A89, A114, A108, A79 callback gauges (#43; 3c126875, d80eca0b, d6a18844, 706eb0d6, 40848039)
- xDS bootstrap: TLS channel credentials (gRFC A65) (#44; 3be10c8a)
- TLS: CRLs (gRFC A69) and SPIFFE bundle verification (gRFC A87) (#45; 0e05c0fb)
- cargo-semver-checks in CI and releases (#56; a40439a0, e3b3d86d)
- Per-call compression algorithm and compression levels (#64; 6817c608)
- Happy Eyeballs: a configurable connection-attempt delay (#65; 1cae065c)
- Client concurrency_limit and rate_limit (#66; 034e1691)
- Client: assume_http2, a TLS handshake timeout, Endpoint getters (#67; bb0071d2)
- Unix sockets: the peer's credentials (peer_cred) (#68; e79589e6)
- unix-abstract: and vsock: targets (#69; 9cbeff32)
- tonic porting helpers: Routes and use_arc_self (#70; ef7197c8)
- Release automation: changelog and notes from issues (#71; 672105e9)
- Google credentials as a companion crate (#76; 03beda13, 58e6a31f, 23914012, 4b3e2088)
- xDS: GCP authentication filter (gRFC A83) (#77; 175ab41e, ad465b6e)
- xDS: HTTP CONNECT through a proxy (gRFC A86) (#78; 3e9f56b6, c5618066)
- xDS: data error handling (gRFC A88) (#79; f9cb84e4)
- xDS: SNI and server name verification (gRFC A101) (#81; 4815d749)
- xDS: GrpcService config (gRFC A102) (#82; be739a04)
- xDS: composite filter (gRFC A103) (#83; 279d3891, 7c785680)
- xDS: weighted shuffle of endpoints (gRFC A113) (#84; 07da6261)
- grpc-web and HTTP/1.1 as a companion crate (#85; 3e83fc8e, 75d6994a, d4f11b1e, 4e0ff693, 4b9116cb)
- SRV records and grpclb (gRFCs A5, A26) (#87; efee1d7d, b456d323, d4125988, bd6a7214, c9970b5e, 885d4bd3, 7603391f, 53665337)
- ALTS credentials (#89; 232fecdf, f2fba7e7, 516381a1, fac28525, 41734ec5, dbfcdc4a, cf46db13, dbc3b694, 815bbcbf)
- Client max_pings_without_data (#90; f2014268)
- User-agent: custom suffix and suppression (#91; 121e46e7)
- :scheme override (#92; a722e6a6)
- Channelz: configurable trace size (#94; dc66e2cd)
- Host-scoped service registration (#95; 6b488803)
- TLS telemetry (gRFC A118) (#97; aaf7e10a)
- TCP telemetry (gRFC A80) (#99; d8e663a4, d9cd213d)
- HTTP/3: 0-RTT resumption, safe methods only (#104; f6ab78fd)
- HTTP/3: QUIC connection migration (#105; 334feb0b)
- HTTP/3: QUIC tuning settings (#106; 3730d8a1)
- io_uring: zero-copy send (SEND_ZC) (#108; b104fbc7)
- io_uring: provided buffer pools for reads (#110; 4edd753b)
- Admin services: one call that includes CSDS (#111; ef90e97b)
- Logs via tracing: call logs and binary-log data as tracing events, with backend recipes (#117; c78402a5, cfdb3d93)
- Sim layer: simulated cluster harness (#120; 65414485, fb8159ce)
- Sim layer: deterministic RPC-level fault injection (#121; 22a281f8)
- Sim layer: virtual-time test helpers (#122; 33ffd775)
- Sim layer: RPC history recorder for linearizability checks (#123; 2e57964f)
- Sim layer: streaming stress workloads (#124; 452693d7)
- Sim layer: fake resolver and xDS control plane that change endpoints mid-run (#125; 55bba454)
- DNS client: resolv.conf search domains, ndots and the hosts file for A/AAAA (as c-ares) (#128; 7162e3ab)
- xDS: LRS custom metrics changes (gRFC A85) (#130; 4c66640a)
- Google credentials: external_account (workload identity federation) (#132; 4cbfb9b9)

### Documentation

- Track every gRFC and its implementations, with a scheduled check (#53; 917a2c8d)
- tonic migration guide and complete examples, run in CI (#61; d5d49f3a, caa26587)
- Roadmap to 1.0: the criteria (#62)
- SECURITY.md: supported versions and the advisory process (#73)
- Issue templates: replay command and versions for simulator failures (#74)
- CONTRIBUTING: the 0.9 processes (coverage, file size, fuzzing, semver) (#75; 3bc27e0f, cf1e79c4, 8f583d0e, fb850d0d, 59289967)
- Performance tuning guide (#102; 9df0f826)
- Check the claimed platforms against CI (#103; cbf34fbd, 94903733)
- docs: a malformed grpc-status is INTERNAL, as in gRPC C++ (cite the source) (#141)
- docs: RST_STREAM FLOW_CONTROL_ERROR is INTERNAL, as in gRPC C++ and the spec (#142)
- docs: how a client reads a non-200 :status (compatibility notes) (#143)
- docs: an endpoint id can repeat in a policy update, once per path (000d9787)
- docs: SECURITY.md's supported versions for 0.9 (6d7e2e10)
- docs: the bug template's version placeholder needs no bump (b841b5bb)

### Testing

- 100% code test coverage (tracking) (#46; c1496c54, d87562b9, 90c0d90f, e5d57e59, dee8881b, f4134c20, 331bd4fa, 33ed3a19, c282416a, b08c906e, b9698355, d52fd3b3, 5137a46b, 84098e2d, 996d5a72, 1f78ee32, 39b25e8a, bdabcb8a, 1850cda4, a134cc11, b122f940, 5927c4f6, 447d9366, 31951a8f, 0d7d44f1, 7bfc2d35, 30db3970, 1c2f0789, d8b14eec, f2ca1e6a, 4f86b83c, db8863d4, 91b4704f, 47c1ac99, 1a512b2d, b1bf93df, d3b06179, 4f5bd233, f3f3a708, bc1cd7be, 0bd8d4a8, a5138ae5, bc573b91, 199c5e73, 817fe81c, 12cc690e, 1c8f1f69, 2e4e0377, 4cf9bcdf, 1b7e41da, 2df358cd, 916fc886, 8d59778b, 05412ceb, 3d4e594e, 232fc926, 1cc840b2, c9206d74, 51fb938b, 23b2c9b2, 6f640b72, 8a1b64a9, 35f21515, 376232aa, 17359d3d, 8589d174, 55c4da8e, d6e494b8, 7cf6bf8c, 8a09715a, a94fb792, 9097b85d, d905e97d, 0cafba79, 48963795, b2e18363, a18cd41d, ca8cf4e0, 98609ddf, 2a346d24, 0376459c, ef376315, ff054bc8, 54e16b95, 6d2e751d, f566cd10, 5ebf02b7, ab74d66f, 97c0e12c, d0a08a49, 354a7f1d, 7baea409, 96b7160c, 8461cd31, 9444231d, da1edf3d, f82b123f, a1e55ce1, ff68b5fe, 86e22dc5, 81743540, 5aa4af90, 82cca0e6, e3abe01d, 0b08702f, aee305d5, 481d82da, 600a756b, 1d2dc26e, 80d09347, 8ce612e6, 44c4fb82, 4274bab9)
- Mature end-to-end testing (tracking) (#47)
- E2E: multi-process tests with real binaries over real sockets (#48; 7e6a9401)
- E2E: run interop automatically on main (or nightly) (#49; dbb5d17f)
- E2E: fault and chaos scenarios on compio-sim (#50; 37bd799b, ad4f5b18)
- E2E: nightly soak job (#51; cb8f3115)
- E2E: build and run every example in CI (#52; 9512304d)
- Fuzzing: parsers of untrusted input, run nightly (#54; db5a30a6, 3a5e5c01, 52d94091, 8a87ffba)
- Miri and sanitizers (ASan, TSan) (#55; 9dfda757, 947afe5b)
- Benchmarks with regression tracking (vs tonic and gRPC C++) (#58; 91c5d786)
- Downstream canary: build and test a downstream project nightly against main (#59; d2c4026f)
- CI: build the docs as docs.rs does (#72; c59f5f2d)
- HTTP/3: interop against more implementations (#107; 6c4dce6d, 657428b7)
- Simulate enough (tracking) (#112)
- Sim e2e scenarios crate; unit and integration tests run on real compio only (#113; 57c1f49f, 23acfce6, bc010403, d6923977, 52d7bda1, 401986ec)
- Simulation: buggify sites on failure paths (#115; 04c0472d, f8f42926)
- Simulation: a report in CI (#116; 4210b02e)
- Interop: cross-language trace propagation test (Go, Java, C++) (#118; 9cce9fe8)
- Flaky test: xds client::tests::reconnects_back_off_until_a_response (real-clock upper bound) (#137; 2f847f58)
- Flaky test: balance::connectivity_of_a_channel_to_one_endpoint (freed port re-bound by another test) (#138; 47927fd1)
- Flaky test: otel queued_calls_the_client_cancels_are_counted (#139)
- Flaky tests: server overload tests rely on timed windows under load (#147; f69dac16)
- Flaky test: redirect::layers_run_once_on_the_core_a_call_is_handed_to (#153; ad4ca238)
- Sim e2e scenarios crate: grpc-compio-sim-e2e (#159; f806050b)
- CI: sim runs only the sim e2e crate; one workspace sim build check (#160; c430e398)
- Tests: unit and integration tests run on real compio only (#161; bf3c8164, d810adf8, faf07886)
- Audit: library behavior must not fork under compio_sim (#162; 13870f33, 7162a69b, ab692bc2, 12c42010, e21bde48, 8ed53b6e)
- CI: parallel seeds with COMPIO_SIM_JOBS once compio-sim#31 is fixed (#163; e9c2e859)
- Flaky tests under load: dns_records::tcp_failures_are_errors, http3_discovery::udp_blocked_falls_back_to_h2_and_backs_off (#167; a37cb430)
- Flaky tests under load: draining silent HTTP/3 client, failed_dials_back_off, closing_the_channel_cancels_its_calls, steering_idle first-per-core (#174; 87e2ac4f)
- flaky: waiting_calls_still_run_during_a_graceful_shutdown (overload tests) (#177; 3003a339)
- flaky: rt::detached_task_keeps_running under load (#179; 7655446a)
- flaky: grpc-compio log-capture tests see no events (tracing-core interest race) (#182; d2221997)
- check: fail on .rs files no module declaration reaches (#186; b1bd9edc)
- tests: overload tests wait on the server, not on timed windows (594c3503)
- tests: steering_limit names a connection by its core and port, not the port alone (25df3300)
- tests: outlier detection sweeps every 1 s and the tests wait up to 60 s (c853b800)
- tests: the per-core HTTP/3 port-0 test runs only where the probe does (523f9502)
- tests: the keep-alive timing test lifts the pings limit; the scheme TLS test needs tls (c2a1f5d4)
- tests: the TCP metrics test runs only where TCP_INFO exists (8e133b6b)
- tests: the TCP metrics helper is gated with its test (bbb99335)
- tests: ignore the stress partition scenario until it ends its streams (d3701271)
- tests: the local-address tests use 127.0.0.1 where loopback has no other address (c705433d)
- tests: a burst of small response messages keeps the client connection (b9e63142)
- tests: cover the xDS code that landed for 0.9 (4e47d44a)
- tests: build cleanly in every CI config (a8f07198)
- tests: the disabled-span tests hide any global subscriber (dbe9fd9a)
- tests: the polling and single-side feature builds compile cleanly (b0e092c3)
- tests: the polling and server-only builds compile cleanly (884bcad4)
- tests: the trace tests' Everything subscriber only with the client feature (cb2b5027)
- tests: xDS channels to TLS servers with odd configs (e15a5a58)
- tests: tests that stop and start a server keep their port (91251337)

### Dependencies

- cargo-deny and cargo-audit in CI (#57; 61844e3c, 8d14b407)
- deps: compio-sim 0.3.2 (2822a033)
- deps: compio-sim 0.4 on compio-dst 0.19.2-dst.3 (f6a5ed97)

### Other

- Google credentials: regional access boundary (x-allowed-locations), as gRPC C++ (#149; fcc6242d)
- Keep downstream project names out of the repository (#150; da017728)
- TCP_INFO metrics under compio-sim; un-gate the A80 test (#166; 52499a5d)
- build: workspace declares grpc-compio-google as a dependency nothing uses (#180; 440ab002)
- ci: api-snapshot finds the pinned nightly without rustup and never truncates api/ (61e7b3da)
- build: compio-sim 0.3.1 (3963cd27)
- build: version 0.9.0 on main (7e03f4e9)
- test(transport): h2_limits servers outlast connections that end early (d05c42b1)
- refactor: drop the sim-only socket paths compio-sim 0.3 makes unneeded (18d1b256)
- xds: cluster drops fail wait-for-ready calls too (e94c632f)
- xds: one parser for C++ experiment guards (7933de77)
- ci: just ci-lite, every configuration CI builds, before every push (16935d3c)
- logging: tests recompute callsite interest under the capture (a1a30638)
- logging: tests keep a second dispatcher alive (bb247189)
- alts: is_running_on_google_cloud is public (aa85d5c8)
- build: fmt and fmt-check use the stable toolchain's rustfmt (444b356e)
- rt: split TCP out of real.rs (#29) (cfdc46e4)
- server: split per_core.rs (#29) (24c1ba70)
- transport: split tls.rs (#29) (3304279e)
- Revert "client: Endpoint::get_tcp_user_timeout reads back the TCP user timeout" (9a7b7030)
- Revert "transport: TCP_USER_TIMEOUT (gRFC A18) on Endpoint, Server, ListenerOptions and TcpConnector" (ae4144d4)
- sim-e2e: the debug-only steering ignore names its tracking issue (bf1ac86c)
- build: no target directory is tracked or packaged (4fd5ff51)
- build: published crates carry their LICENSE, and no test key material (5a22b914)
- interop: cpp>rust-tonic timeout_on_sleeping_server is a known upstream race (22742184)
- ci: a patch of an older line doesn't become the latest GitHub release (0f68b598)

<!-- END GENERATED -->

## [0.8.1] - 2026-12-20

grpc-compio 0.8.1 is a bug-fix release of 0.8.0. It has no API changes: to upgrade, change the version to `0.8.1`. Crates that run their tests under compio-sim (`--cfg compio_sim`) also move to compio-sim 0.3; see Dependencies.

### Fixed

- HTTP/3: a unary call that the client abandons after sending its whole request is now cancelled on the server right away, even while the handler is idle, as it is over HTTP/2. The handler sees the cancellation, and observers end the call with `CANCELLED`. Before, only the call's deadline ended it (0.8.0 Known issue). The server now watches each request stream for the client's STOP_SENDING. No API change (#17; 71e2a15, b2a254f).
- A server's graceful stop no longer hangs on an idle HTTP/2 connection whose client stays silent. A drain sends GOAWAY followed by a PING, and the final GOAWAY used to wait for that PING's acknowledgement; a client that never read or never answered PINGs kept the connection, and the server's stop, waiting forever (with or without `route_by`). Now the client has 1 s to acknowledge; after that the server sends the final GOAWAY and closes the connection as soon as it has no streams. Calls still in flight still run to completion with no deadline. The same bound applies to idle, age and requested drains. No API change (#40; 404dc10).
- A bidi call whose server answers before the client's request ends now stops the request at once: the task sending the request is dropped, along with the caller's request stream, as soon as the response ends (or the call fails or its deadline passes). Before, the task waited on a request stream that had nothing more to send until the caller dropped the response stream, keeping the request stream and anything it holds alive. Affects HTTP/2 and HTTP/3. No API change (#126; 67482be).
- A client-streaming call whose server answers (or fails the call) before the client's request ends now returns that answer at once, as tonic and gRPC C++ do. Before, `Grpc::client_streaming` sent the whole request before reading the response, so the call hung until the request stream ended, or until its deadline if the stream never ended. The rest of the request is no longer sent, and the request stream is dropped. Affects every transport. No API change (#127; 6a8c51d).
- A channel no longer drops an endpoint whose addresses another endpoint already uses at a different path. The channel kept one endpoint per subchannel, so a second endpoint with the same addresses was dropped with its path and attributes. With two xDS clusters sharing one backend address, the second cluster's calls failed with `UNAVAILABLE` ("weighted_target has no targets"). Now each (subchannel, path) pair is an endpoint and only the connection is shared, as in gRPC C++. No API change (#135; cca8613).
- HTTP/3 per-core servers bound to port 0 (`bind_http3_per_core`, `serve_per_core_http3`) no longer risk sharing their UDP port with another server. For UDP, Linux gives a port-0 bind with `SO_REUSEPORT` a port that another such socket of the same user may already hold, and the new sockets then joined that socket's reuseport group: the kernel split datagrams between the two servers, so clients failed handshakes (wrong certificate) or lost connections. With port 0, the port is now one no UDP (and, for `serve_per_core_http3`, no TCP) socket holds. An explicit port behaves as before. A per-core HTTP/3 server on port 0 also no longer fails to start when another bind takes its probed port: on `AddrInUse` the group binds again on a new port, up to 8 times. No API change (#136; 2e32c70, 625ed6f).
- `Duration::MAX` as a timeout now means "never" instead of panicking. Timers added a configured `Duration` to an `Instant`, which panics when the sum overflows the clock, and jitter scaled durations with `mul_f64`, which panics past `Duration::MAX`. This affected `Endpoint::timeout` (every call), `Endpoint::idle_timeout`, keep-alive, `connect_backoff`'s `max_delay`, `Server::timeout`, `keepalive`, `max_connection_idle`/`age`/`grace`, `handshake_timeout`, and RLS `max_age`/`stale_age`. No API change (81b4f08).
- HTTP/3: a server's `alt-svc` header with an `ma=` (max-age) larger than about 2^63 seconds no longer crashes the client. A peer could send one to panic any client that reads `alt-svc` (81b4f08).
- macOS: a very long or "never" timeout no longer panics. On macOS, kqueue rejects a timer a century away, and compio turned that into a panic. The runtime's `sleep`, `sleep_until`, `timeout` and `timeout_at` now arm no timer for a deadline 50 years or more away, and reach any other far deadline in steps of at most a year. The QUIC keep-alive interval is capped at a year too (81fc809).

### Improved

- compio-sim: a `CONNECT core-K` connection is now handed over to core K and served there on compio-sim too, as on compio, so simulated tests see real connection steering. Before, the simulator answered with the accepting core and let the calls hop (#21; 6161598).
- Tests and flaky tests fixed: CONNECT steering edge cases (#16), h2spec conformance cases documented (the server's handling was already correct; #18), a per-core Unix socket test that could dial before the core listened (#19), the 13 tests of the old simulator ported to compio-sim (#20), and keep-alive PING tests that depended on timings (#119).

### Dependencies

- compio-sim 0.3 (#41; 559e8cc): 0.8.0 pinned `compio-sim = "=0.2.1"`, and 0.8.1 takes `compio-sim = "0.3"` (a caret requirement), with `compio-dst = "=0.19.2-dst.2"` and `compio-dst-io = "=0.10.1-dst.2"`. This matters only for builds with `--cfg compio_sim`, and normal builds are unaffected. A crate that runs its tests under compio-sim must move to compio-sim 0.3 alongside grpc-compio 0.8.1.
  - Under `--cfg compio_sim`, bump compio-sim and compio-dst together, since grpc-compio needs both at these versions. In compio-sim 0.3, `Error::Livelock` gains a `cause`.
  - compio-sim 0.3 follows Linux when binding a port that still has connections: the bind needs `SO_REUSEADDR`.

### Documentation

- `Lookup::Core` names the core that owns the key (#22).
- A guide to migrating from tonic, with complete examples (the `migrating-from-tonic` skill).

## [0.8.0] - 2026-12-20

### Highlights

grpc-compio 0.8 is the API release: every public name follows one set of rules (tonic's names where tonic has the concept, `impl Into<Option<T>>` for optional settings, `*Error` enums), and every type has one home.

- **Core routing, reworked:** your `Router` and `Placement` decide which core owns a call; the server hands the call to that core, and `CoreAwareChannel` steers later calls to it over HTTP/2 (`CONNECT core-K`) and HTTP/3 (connection IDs, with a reuseport BPF program on Linux).
- **One observer for servers and channels:** `Channel::observer` and `Endpoint::observer` take the server's `service::CallObserver`.
- **Companion crates as layers and observers:** fault injection, ORCA load reports, OpenTelemetry, `CallLog` and `BinaryLog` add to a channel instead of wrapping it.
- **One call filter:** `Server::call_filter` replaces `Server::tap`.
- **Per-core memory budget:** `LoadShed::max_buffered_bytes`.
- **Happy Eyeballs (gRFC A61)**, xDS authority rewriting (gRFC A81) and configuration kept while the management server is unreachable (gRFC A57).

### Upgrading

Most upgrades are find-and-replace. The [v0.8.0 release](https://github.com/mattisonchao/grpc-compio/releases/tag/v0.8.0) lists every old name with its replacement.
