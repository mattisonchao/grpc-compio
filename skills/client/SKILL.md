---
name: client
description: Configure grpc-compio clients: Endpoint options, Channel, load balancing (pick_first, round_robin, custom pickers), resolvers, connectivity states, wait-for-ready and deadlines. Use when connecting to servers or tuning how calls reach them.
---

# Client

A `Channel` carries calls to one server, or to several when balanced. A generated client wraps a channel; its methods take `&self`, so one client runs many calls at once.

```rust
use std::time::Duration;
use grpc_compio::client::Endpoint;

let channel = Endpoint::from_static("http://[::1]:50051")
    .connect_timeout(Duration::from_secs(5))
    .timeout(Duration::from_secs(10))
    .connect_lazy();
let client = GreeterClient::new(channel);
let (a, b) = futures_util::join!(
    client.say_hello(HelloRequest { name: "a".into() }),
    client.say_hello(HelloRequest { name: "b".into() }),
);
```

- `GreeterClient::connect("http://...")` dials now and fails if it can't; `Endpoint::connect_lazy()` (or `Channel::from_endpoint`) dials on the first call.
- `Channel` is cheap to clone (an `Rc`) and `!Send`: it belongs to the slot that made it. Make one per slot.
- Generated clients also have `send_compressed`, `accept_compressed`, `max_decoding_message_size` (default 4 MiB) and `max_encoding_message_size` (default no limit).
- `channel.interceptor(i)` runs your code around every call of the channel, and the generated `GreeterClient::with_interceptor(channel, i)` around one client's: an async closure over the call's path and its `&mut Request<()>`, or a `ClientInterceptor` ([interceptors-and-observers](../interceptors-and-observers/SKILL.md#interceptors)).
- `channel.ready().await` connects now; `is_connected()` says whether a connection is up; `close()` closes every connection (their calls fail `Cancelled`) and the next call dials again.

## Endpoint options

| Method | Default | What it does |
|---|---|---|
| `from_static` / `from_shared` | | `http://host:port`, `https://...`, or `unix:path` / `unix:///abs/path` |
| `connect_timeout` | 20 s | Longest a dial may take |
| `connect_backoff(base, multiplier, max)` | 1 s, x1.6, 120 s | Delay between failed connection attempts (with ±20% jitter) |
| `timeout` | none | Default deadline for every call |
| `concurrency_limit(n)` | none | At most `n` calls in flight per channel (and its clones); more wait in order, or fail `DEADLINE_EXCEEDED` at their deadline without being sent (tonic's) |
| `rate_limit(n, per)` | none | At most `n` calls started per period `per`; more wait for the next period, or fail at their deadline (tonic's). Taken after the concurrency place |
| `http2_keep_alive_interval` | off | PING after this long without reading |
| `keep_alive_timeout` | 20 s | Close if the PING isn't answered in time |
| `keep_alive_while_idle` | false | Also ping with no call open |
| `http2_max_pings_without_data` | 2 | Keep-alive PINGs sent with nothing sent in between, then none until a call sends (gRPC C++); `None` for no limit |
| `tcp_nodelay` | on | `TCP_NODELAY` on each connection |
| `tcp_tx_zerocopy` | off (`None`) | Writes of at least this many bytes go zero-copy (io_uring `SEND_ZC`; C++ suggests 16 KiB). See [performance](../performance/SKILL.md#zero-copy-sends) |
| `tcp_keepalive`, `tcp_keepalive_interval`, `tcp_keepalive_retries` | off | TCP keep-alive (idle time, probe interval, probe count; tonic's setters): the kernel finds a vanished server even with no call open and no PINGs |
| `local_address` | none | Source IP each connection binds before it connects (tonic's name), for target addresses of its family; HTTP/3 too |
| `happy_eyeballs_delay` | 250 ms (100 ms–2 s) | Happy Eyeballs connection attempt delay between a target's addresses and pick_first's endpoints (gRFC A61; gRPC C++'s setting) |
| `tcp_user_timeout` | the `keep_alive_timeout` while keep-alive PINGs are on, else unset | `TCP_USER_TIMEOUT` (gRFC A18, Linux only): how long sent data may go unacknowledged before the kernel drops the connection, so a server that stopped acknowledging fails calls `UNAVAILABLE` before their deadline; `None` leaves it unset. `TcpConnector::tcp_user_timeout` for a custom connector |
| `max_connections` | 1 (max 10) | Connections per address when the server's `MAX_CONCURRENT_STREAMS` is reached (gRFC A105) |
| `initial_stream_window_size` / `initial_connection_window_size` | 1 MiB / 16 MiB | HTTP/2 windows |
| `max_frame_size` | 16 KiB | Largest HTTP/2 frame accepted (`SETTINGS_MAX_FRAME_SIZE`) |
| `http2_max_local_error_reset_streams` | h2's, 1024 | Most streams the channel may reset for server protocol errors; past it, `GOAWAY` `ENHANCE_YOUR_CALM` |
| `http2_max_header_list_size` | 16 KiB | Most response metadata (headers, or trailers) a call takes, announced in `SETTINGS_MAX_HEADER_LIST_SIZE`; more fails `RESOURCE_EXHAUSTED` (gRPC C++'s hard limit) |
| `http2_soft_max_header_list_size` | 8 KiB | Above this, some responses fail `RESOURCE_EXHAUSTED` at random, more the closer to the hard limit (gRPC C++'s soft limit) |
| `http2_header_table_size` | 4096 | HPACK table the server may use for what it sends (`SETTINGS_HEADER_TABLE_SIZE`) |
| `http2_encoder_header_table_size` | the server's offer | Cap on the HPACK table the channel compresses its headers with; 0 turns indexing off |
| `http2_scheme` | from TLS | `:scheme` calls send (gRPC C++ `GRPC_ARG_HTTP2_SCHEME`); `None` = `https` over TLS, else `http` |
| `user_agent` | none | Sent before `grpc-compio/<version>` (gRPC C++ primary user agent) |
| `user_agent_suffix` | none | Sent after it (secondary user agent) |
| `surface_user_agent` | true | `false` leaves `grpc-compio/<version>` out; with neither of the above, no `user-agent` |
| `tls_config` | none | TLS with a `ClientTlsConfig` (`tls` feature) |
| `tls_handshake_timeout` | none | Limit on the TLS handshake alone (`tls` feature); `connect_timeout` still covers TCP plus the handshake, as gRPC C++ |
| `http3` | false | Calls over HTTP/3 (`http3` feature, TLS only) |
| `authority` | the URI's | `:authority` every call carries (see [Authority](#authority)) |

A server GOAWAY with `too_many_pings` doubles the keep-alive interval, as gRFC A8 asks.

Getters read the settings back, with tonic's names: `uri()`, `get_tcp_nodelay()`, `get_connect_timeout()`, `get_tcp_keepalive()`, `get_tcp_keepalive_interval()`, `get_tcp_keepalive_retries()` and `get_tls_handshake_timeout()`.

Request metadata bigger than what the server announced (`SETTINGS_MAX_HEADER_LIST_SIZE`) fails the call `RESOURCE_EXHAUSTED` before it is sent; the connection is fine for other calls. A server that answers HTTP 431 (as tonic does over its limit) ends the call `UNKNOWN`, as gRPC's HTTP status mapping says, with a message that names the metadata size as the cause.

## Authority

Calls carry the target's `host:port` as `:authority` (a resolver target's first address). Behind a proxy or ingress that routes by virtual host, change it per channel or per call, with `Endpoint::origin` and `Request::set_authority` (gRPC C++: the default authority and `ClientContext::set_authority`):

```rust
let endpoint = Endpoint::from_static("http://10.0.0.7:8080")
    .origin("http://api.example.com".parse()?); // every call on the channel

let mut request = Request::new(HelloRequest { name: "x".into() });
request.set_authority("tenant-a.example.com".parse()?); // this call only
```

- Only the header changes: connections go to the URI's address, and over TLS the server name sent and checked stays `ClientTlsConfig::domain_name`, else the URI's host. Set `domain_name` too when the certificate names the authority.
- Over TLS, a call's own authority must be that checked name or one the server's certificate is valid for; any other fails with `Unauthenticated` before it is sent, as in gRPC C++. The channel's default is not checked.
- The default applies on HTTP/3 and to a resolver's template endpoint. A `SlotAwareChannel`'s steered connections keep the channel's authority and TLS server name, not the `slot-K` CONNECT target.
- Call credentials name the service by the channel's authority. With xDS, `XdsResolver::with_authority` matches virtual hosts by the same authority.
- The server reads it with `Call::authority()`, and a handler with `request.authority()` (`:authority`, or `Host` over HTTP/1.1). A received request passed on to a client still goes out with the channel's authority unless `set_authority` is called on it.

## Balancing and resolvers

```rust
use grpc_compio::client::{Change, Channel, Endpoint};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::{DnsResolver, StaticResolver};

// Fixed endpoints, round_robin:
let a = Channel::balance_list([
    Endpoint::from_static("http://10.0.0.1:50051"),
    Endpoint::from_static("http://10.0.0.2:50051"),
]);
// Addresses from a resolver; the template gives settings and authority:
let b = Channel::balance_with(
    Endpoint::from_static("http://my-service.default.svc:50051"),
    DnsResolver::new("my-service.default.svc", 50051),
    Policy::PickFirst,
);
let c = Channel::balance_with(template, StaticResolver::new(addrs), Policy::RoundRobin);
// Endpoints you add and remove, round_robin, as tonic's balance_channel:
let (d, endpoints) = Channel::balance_channel::<&str>(16);
endpoints.try_send(Change::Insert("a", Endpoint::from_static("http://10.0.0.3:50051")))?;
endpoints.try_send(Change::Remove("a"))?;
```

`balance_channel` dials each endpoint with its own settings; nothing applies to the whole channel (no default deadline, call credentials or observers), so use `balance_with` for those. Calls wait for the first insert.

| Policy | Connects to | Calls go to |
|---|---|---|
| `Policy::PickFirst` (default) | the first address that works, trying them in order | that one connection |
| `Policy::RoundRobin` | every address | the ready ones in turn, from a random start |
| `Policy::custom(picker)` | every address, as round_robin | the ready backend your `Picker` chooses |

A `Picker` sees the call's path and metadata and the ready `Backend`s (each with `uri()` and `address()`), and returns an index; it runs on the call path, so it takes `&self` (keep state in a `Cell`). For every other policy gRPC's service config can name (ring hash, weighted round robin, least request, priority, ...), and for writing a whole policy of your own, connect side included, see [load-balancing](../load-balancing/SKILL.md).

```rust
use grpc_compio::client::lb::{Backend, PickInfo, Picker, Policy};

struct ByShard;
impl Picker for ByShard {
    fn pick(&self, call: &PickInfo<'_>, ready: &[Backend]) -> usize {
        let shard = call.metadata().get("x-shard")
            .and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0);
        shard % ready.len()
    }
}
let policy = Policy::custom(ByShard);
```

Resolvers: `StaticResolver` yields its list once. `ManualResolver` (the `test-util` feature) is fed by hand: keep a clone, then `update(addresses)` or `fail(message)`; tests use it to move a channel through every state. To change an application's endpoints by hand, use `Channel::balance_channel`. `DnsResolver` looks the name up when the channel starts, then again when the channel asks (a connection failed or a server sent GOAWAY), at most once every 30 s (`min_time_between_resolutions`), as gRPC C++ and grpc-go; it retries failed lookups after 1 s, doubling to 30 s, and polls only if `refresh_interval` is set. Implement `Resolver` (`async fn next`, cancel safe, and optional `resolve_now`) for a registry such as Kubernetes or Consul. An error or an empty list fails calls with `Unavailable` until a list arrives.

## How a call finds a connection

```mermaid
flowchart LR
    call["call on a client"] --> snap["picker snapshot"]
    snap -->|Picker chooses when Ready| sc1
    res["Resolver task"] -->|address lists| drv["channel driver and policy"]
    drv -->|publishes| snap
    drv --> sc1["subchannel 10.0.0.1"]
    drv --> sc2["subchannel 10.0.0.2"]
    sc1 -->|state changes| drv
    sc1 --> c1["HTTP/2 connection"]
    sc1 --> c2["extra connection (max_connections_per_address)"]
    sc2 --> c3["HTTP/2 connection"]
```

The channel's driver task starts on the first call, runs the resolver and the policy, and keeps one subchannel per address. It publishes an immutable snapshot; a call reads it and picks synchronously, waiting only when the snapshot says to. Inside the subchannel, the call takes the first connection with a stream to spare. If the server sends GOAWAY before the call's stream went out, the call is picked again once. Dropping the last channel clone stops the driver and every subchannel.

## Connectivity states

```mermaid
stateDiagram-v2
    [*] --> Idle: subchannel created
    Idle --> Connecting: policy connects it
    Connecting --> Ready: server sent its SETTINGS
    Connecting --> TransientFailure: dial failed, closed early or timed out
    TransientFailure --> Idle: backoff over
    Ready --> Idle: last usable connection closed or sent GOAWAY
    Idle --> Shutdown: address removed or channel dropped
    Ready --> Shutdown: address removed or channel dropped
    Shutdown --> [*]
```

Each subchannel moves through these states; the backoff is `Endpoint::connect_backoff`. round_robin and a failing pick_first reconnect an `Idle` subchannel at once; pick_first goes `Idle` when its connection ends and the next call starts a new pass. A subchannel shuts down when its address is removed, which lets its calls finish first, or when the last channel clone is dropped. The channel's own state is the policy's: `Idle` before the first call (and after `close`), `Connecting`, `Ready` when a subchannel is, `TransientFailure` when every address failed (round_robin stays there until one is ready).

| Channel state | A new call |
|---|---|
| Idle | waits, and makes the channel connect |
| Connecting | waits |
| Ready | goes to the picked connection |
| TransientFailure | fails with the last error (usually `Unavailable`), or with wait-for-ready waits |

The channel publishes its state as a `ConnectivityState`, as gRPC's connectivity semantics define it. `Channel::state(try_to_connect)` reads it without waiting (with `true`, an `Idle` channel starts connecting), and `wait_for_state_change(from)` returns once it differs from `from`:

```rust
use grpc_compio::ConnectivityState;

let mut state = channel.state(true);
while state != ConnectivityState::Ready {
    state = channel.wait_for_state_change(state).await;
}
```

`Shutdown` is in the enum for gRPC's full set of states, but a channel you can still ask is never in it: it shuts down only when its last clone is dropped. To give up after a while, race the wait against a timer.

## Deadlines, wait-for-ready, cancellation

```rust
let mut request = grpc_compio::Request::new(HelloRequest { name: "x".into() });
request.set_timeout(Duration::from_millis(500)); // sent as grpc-timeout
request.set_wait_for_ready(true);                // wait out TransientFailure
let cancel = request.cancellation_handle();      // cancel.cancel() ends the call
let reply = client.say_hello(request).await;
```

- The deadline is the shorter of `Request::set_timeout` and `Endpoint::timeout` (for a balanced list, the first endpoint's). It covers waiting for a connection too, so a wait-for-ready call ends with `DeadlineExceeded`, not forever.
- Without wait-for-ready, a call fails fast while the channel is in `TransientFailure`.
- In a handler, `request.propagate_from(&incoming)` makes the outgoing call a child of the call being served (gRPC C++ `ClientContext::FromServerContext`): it ends by the parent's deadline if that is sooner, and is cancelled when the parent is cancelled (client reset, lost connection, deadline passed), even on another task or slot. A parent that ends normally cancels nothing. `propagate_from_with(&incoming, PropagationOptions::new().deadline(false))` takes only what you choose.

## Which server answered

A response names the server that answered it, as grpc-go's `grpc.Peer` call option does:

```rust
let response = client.say_hello(HelloRequest { name: "x".into() }).await?;
let address = response.remote_addr();  // Option<SocketAddr>: TCP and QUIC only
let chain = response.peer_certs();     // Option<Arc<Vec<CertificateDer>>>: over TLS, leaf first
```

- `remote_addr()` is `None` on Unix sockets and in-process connections. After a transparent retry, it is the server of the retry.
- `peer_certs()` (`tls` feature) is the certificate chain the server presented, from the TLS session on HTTP/2 or the QUIC connection on HTTP/3; `None` on plaintext.
- On a streaming call, `ClientStream` has the same `remote_addr()` and `peer_certs()`.

## See also

- [server](../server/SKILL.md): keep-alive, GOAWAY and limits on the other end.
- [architecture](../architecture/SKILL.md): one runtime per slot, and the life of a call.
