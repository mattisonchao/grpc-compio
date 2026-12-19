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
- `Channel` is cheap to clone (an `Rc`) and `!Send`: it belongs to the core that made it. Make one per core.
- Generated clients also have `with_interceptor`, `send_compressed`, `accept_compressed`, `max_decoding_message_size` (default 4 MiB) and `max_encoding_message_size` (default no limit).
- `channel.ready().await` connects now; `is_connected()` says whether a connection is up; `close()` closes every connection (their calls fail `Cancelled`) and the next call dials again.

## Endpoint options

| Method | Default | What it does |
|---|---|---|
| `from_static` / `from_shared` | | `http://host:port`, `https://...`, or `unix:path` / `unix:///abs/path` |
| `connect_timeout` | 20 s | Longest a dial may take |
| `timeout` | none | Default deadline for every call |
| `http2_keep_alive_interval` | off | PING after this long without reading |
| `keep_alive_timeout` | 20 s | Close if the PING isn't answered in time |
| `keep_alive_while_idle` | false | Also ping with no call open |
| `max_connections` | 1 (max 10) | Connections per address when the server's `MAX_CONCURRENT_STREAMS` is reached (gRFC A105) |
| `initial_stream_window_size` / `initial_connection_window_size` | 1 MiB / 16 MiB | HTTP/2 windows |
| `user_agent` | `grpc-compio/<version>` | Prefix for the user agent |
| `tls_config` | none | TLS with a `ClientTlsConfig` (`tls` feature) |
| `http3` | false | Calls over HTTP/3 (`http3` feature, TLS only) |

A server GOAWAY with `too_many_pings` doubles the keep-alive interval, as gRFC A8 asks.

## Balancing and resolvers

```rust
use grpc_compio::client::{Channel, DnsResolver, Endpoint, Policy, StaticResolver};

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
```

| Policy | Connects to | Calls go to |
|---|---|---|
| `Policy::PickFirst` (default) | the first address that works, trying them in order | that one connection |
| `Policy::RoundRobin` | every address | the ready ones in turn, from a random start |
| `Policy::custom(picker)` | every address, as round_robin | the ready backend your `Picker` chooses |

A `Picker` sees the call's path and metadata and the ready `Backend`s (each with `uri()` and `address()`), and returns an index; it runs on the call path, so it takes `&self` (keep state in a `Cell`). The connect side of a policy is not pluggable.

```rust
use grpc_compio::client::{Backend, PickInfo, Picker, Policy};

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

Resolvers: `StaticResolver` yields its list once. `DnsResolver` looks up again every 30 s (`refresh_interval`), soon after a connection fails (at most once a second), and retries failures after 1 s doubling to 30 s. Implement `Resolver` (`async fn next`, cancel safe, and optional `resolve_now`) for a registry such as Kubernetes or Consul. An error or an empty list fails calls with `Unavailable` until a list arrives.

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
    sc1 --> c2["extra connection (max_connections)"]
    sc2 --> c3["HTTP/2 connection"]
```

The channel's driver task starts on the first call, runs the resolver and the policy, and keeps one subchannel per address. It publishes an immutable snapshot; a call reads it and picks synchronously, waiting only when the snapshot says to. Inside the subchannel, the call takes the first connection with a stream to spare. If the server sends GOAWAY before the call's stream went out, the call is picked again once. Dropping the last channel clone stops the driver and every subchannel.

## Connectivity states

```mermaid
stateDiagram-v2
    [*] --> Idle: subchannel created
    Idle --> Connecting: policy connects it
    Connecting --> Ready: HTTP/2 handshake done
    Connecting --> TransientFailure: dial failed or connect_timeout
    TransientFailure --> Idle: backoff over
    Ready --> Idle: last usable connection closed or sent GOAWAY
    Idle --> Shutdown: address removed or channel dropped
    Ready --> Shutdown: address removed or channel dropped
    Shutdown --> [*]
```

Each subchannel moves through these states; backoff is 1 s, then x1.6 up to 120 s, ±20% jitter. round_robin and a failing pick_first reconnect an `Idle` subchannel at once; pick_first goes `Idle` when its connection ends and the next call starts a new pass. `Shutdown` (not a named enum state) is reached from any state when the address is removed, which lets its calls finish first, or when the last channel clone is dropped. The channel's own state is the policy's: `Idle` before the first call (and after `close`), `Connecting`, `Ready` when a subchannel is, `TransientFailure` when every address failed (round_robin stays there until one is ready).

| Channel state | A new call |
|---|---|
| Idle | waits, and makes the channel connect |
| Connecting | waits |
| Ready | goes to the picked connection |
| TransientFailure | fails with the last error (usually `Unavailable`), or with wait-for-ready waits |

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

## See also

- [server](../server/SKILL.md): keep-alive, GOAWAY and limits on the other end.
- [architecture](../architecture/SKILL.md): one runtime per core, and the life of a call.
