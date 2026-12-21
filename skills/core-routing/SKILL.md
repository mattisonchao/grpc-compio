---
name: core-routing
description: Run each call on the core that owns its key (a shard, a tenant) with Server::route_by and your own Router and Placement, learn the owner from the compio-owner-core hint, and send calls straight to it with CoreAwareChannel. Use when per-core state is split by a header key and calls must reach the key's core.
---

# Core routing

A thread-per-core service can keep each piece of state (a shard, a tenant) on one core. Core routing runs every call on the core that owns its key, whichever core accepted its connection.

Everything is in `grpc_compio::routing`.

## When to use it

- **Use it** when state is split by a key that every call carries in its headers, and each part lives on one core in a plain `RefCell`: a store with a shard per core, a tenant per core, a session cache keyed by user.
- **Don't** when the service is stateless, or its state is `Send + Sync` and shared by every core: the default already runs each call where it arrives, with no hop ([shared state](#shared-state-without-routing)).
- **Don't** when the key is only in the message body: the router runs before the body is read. Put the key in a header.

## What it is

Every server has a router. The default one keeps every call on the core that accepted it: no hop, no hint, no steering, as in plain gRPC. Hello world stays `Server::builder().add_service(..).serve(addr)`.

`route_by(placement, router)` replaces the default with your own pair. You say **where**:

- a **`Router`** finds the key a call is for, from its method path and request headers;
- a **`Placement`** says which core owns that key.

grpc-compio does **how**. Once `route_by` is set:

- **The hop.** A call that arrives on the wrong core is handed, unread, to its owner core.
- **The hint.** The response names the owner core in a `compio-owner-core` header.
- **Steering.** A client that learned the hint can open a connection that is served on the owner core, so later calls need no hop.

Any client works with a routed server: one that ignores the hint still gets every call answered, through the hop. A wrong guess anywhere costs speed, never correctness: the server always checks the owner again.

## A routed server

Each core builds its own server. `PerCore::serve` passes each core's closure its `Core`. `.core(&core)` joins the server to the other cores, and `.route_by` routes by the `shard-id` header:

```rust
use std::cell::RefCell;
use std::collections::HashMap;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Core, CoreId, Lookup, Placement, Route, RouteKey};
use grpc_compio::server::{PerCore, Server};
use grpc_compio::{Request, Response, Status};

pub mod kv {
    grpc_compio::include_proto!("kv");
}
use kv::store_server::{Store, StoreServer};
use kv::{GetReply, GetRequest};

/// The shards this core owns: a plain `RefCell`, only this core touches it.
#[derive(Default)]
struct Shards(RefCell<HashMap<u64, String>>);

impl Store for Shards {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetReply>, Status> {
        let shard = request.get_ref().shard;
        let value = self.0.borrow().get(&shard).cloned();
        let value = value.ok_or_else(|| Status::not_found(format!("shard {shard}")))?;
        Ok(Response::new(GetReply { value }))
    }
}

/// The router: the key is the `shard-id` header. The client runs it too.
fn by_shard(_path: &str, metadata: &MetadataMap) -> Route {
    match metadata.get("shard-id").and_then(|v| v.to_str().ok()) {
        None => Route::Here, // no key: run where it arrived
        Some(id) => match id.parse::<u64>() {
            Ok(id) => Route::Key(RouteKey::from(id)),
            Err(_) => Route::Reject(Status::invalid_argument("bad shard-id")),
        },
    }
}

/// The placement: shard `k` lives on core `k % cores`.
#[derive(Clone)]
struct Modulo(u32);

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Core(CoreId::new((key.get() % u64::from(self.0)) as u32))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = PerCore::new(4).serve("[::]:50051".parse()?, |core: Core| {
        Server::builder()
            .core(&core)
            .route_by(Modulo(core.count()), by_shard)
            .add_service(StoreServer::new(Shards::default()))
    })?;
    server.join()?;
    Ok(())
}
```

- `Route::Here` runs the call on the accepting core without asking the placement. `Route::Reject(status)` answers with `status` there, and the handler doesn't run.
- `RouteKey` is a `u64`: `RouteKey::from(7)`, or `RouteKey::from_bytes(b"tenant-a")` for strings (XXH3-64, seed 0).
- `route_by` without `.core(&core)` is a setup mistake: every `serve*` method returns `transport::Error::Config` before it binds anything. To run the cores yourself (your own threads, or a compio-sim test), make them with `Core::group(n)`.
- One core has one server: it takes the core's hand-offs and steered connections. A second server given a `Core` that another server serves as now fails with `transport::Error::Config` ("core N of this group already has a server; give each server its own core"), before it binds anything, and the first keeps serving. Once a server stops, a new server can serve as its core (a restart works).
- The example crate in this folder ([`src/lib.rs`](src/lib.rs)) has two placements to copy: `HashPlacement`, a hash of the key over the cores, and `TablePlacement`, which puts each new key on the core with the fewest keys. Its [tests](tests/routing.rs) serve both end to end.

## The `Placement` trait

```rust
pub trait Placement: Clone + 'static {
    fn lookup(&self, key: RouteKey) -> Lookup;
    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<CoreId>>>> { /* None */ }
}
pub enum Lookup { Core(CoreId), Here, Miss }
```

- **`lookup` is sync and runs on every routed call**, on the core the call is on. It reads that core's own copy (each core has its own clone, so no `Send` and no locks), and must never wait.
- **`Lookup::Here`** runs the call where it is: the key has no owner (yet).
- **`resolve` is async and runs only after `Lookup::Miss`.** It can take a lock, ask a control thread or a remote service, or place the key now. `None` runs the call where it is. The default answers `None` at once, so a placement that never misses (a hash) doesn't write it.
- **"Missing" covers every case that needs a wait:** a key seen for the first time, and a key that moved or was deleted. The old owner no longer has it, gives the call back, and the accepting core asks again.
- **Remember what you resolve.** Store the answer in the core's copy, so the next call for the key is a plain `lookup`. `TablePlacement` in the example crate shows how.

Which to pick:

| Placement | Suits | Trade-off |
|---|---|---|
| Table (least loaded) | A bounded set of long-lived keys: shards, tenants | Exact balance. One `resolve` per key per core. |
| Hash | Many keys, or short-lived ones | Never misses, no shared state. Uneven with few keys per core: 8 keys on 8 cores leave about 2.7 cores idle, and the busiest has 2.6 times its share. |

Routed calls cross cores, so where the cores run matters. On a machine with several NUMA nodes a hop is cheaper within a node: pin the cores with `PerCore::new(n).cpu_placement(CpuPlacement::Pack)`, and give the cores that `route_by` sends control work to CPUs of their own with `CpuPlacement::Explicit` ([server](../server/SKILL.md#pinning-cores-to-cpus)). Don't confuse the two: a `Placement` says which core owns a key, a `CpuPlacement` which CPU runs a core.

## Shared state without routing

You don't need `route_by` to share state between cores. With the default router, a call runs on the core that accepted its connection, so give every core the same state: create it once, outside the per-core closure, and clone it into each core's service.

```rust
let shared = Arc::new(RwLock::new(HashMap::new())); // or Mutex, or a concurrent map
let server = PerCore::new(4).serve(addr, move |_core| {
    Server::builder().add_service(StoreServer::new(Store { map: shared.clone() }))
})?;
```

Use `route_by` when the state is large or hot and splits by a header key, so each core can keep its part in a plain `RefCell`.

## The hint: `compio-owner-core`

```
compio-owner-core: 3
```

A routed server tells the client which core owns the call's key: the core the placement named, in decimal. Nothing else (no key, no version, no core count).

- **When:** on every call that has an owner core and didn't arrive on a connection steered to that core. A call that landed right carries nothing.
- **Where:** in the response headers. When the response is Trailers-Only (an error before any message), it is in that single header block. At most once per response. The handler's own response metadata is untouched.
- **Timing:** it comes with the response headers: with the reply of a unary call, with the first message of a stream. A quiet stream delivers it late; that's fine, since the hint is for the next call.
- Old clients ignore it.

## Calling with `CoreAwareChannel`

```rust
use grpc_compio::client::{CoreAwareChannel, Endpoint};

let channel = CoreAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"))
    .route_by(by_shard)       // the same Router as the server's
    .hint_capacity(65_536);   // optional: the LRU bound (default 65,536)
let mut client = StoreClient::new(channel.clone());

let mut request = Request::new(GetRequest { shard: 7 });
request.metadata_mut().insert("shard-id", "7".parse()?); // the key is written once
let reply = client.get(request).await?;
```

- **The same router.** The channel runs your `Router` on each outgoing call's path and headers to find its key. It never sees the server's placement, and the server never trusts the client's choice.
- **The hint cache.** `RouteKey → core`, an LRU of `hint_capacity` entries, in memory. Written from `compio-owner-core`, keyed by the key the channel found before sending; a newer hint overwrites an older one. `cached_core(key)` shows an entry. A missing or stale entry costs one hop, whose hint corrects it.
- **Steered connections.** For a key whose core `K` is cached, the call goes on a connection steered to `K`, which the server serves on core `K`: over HTTP/2, a TCP connection to the server's port that starts with `CONNECT core-K` before TLS and HTTP/2 ([wire.md](wire.md)); over HTTP/3, a QUIC connection whose connection ID names `K` ([HTTP/3](#http3)). If none is open yet, the channel opens one in the background and sends this call on the ordinary connection meanwhile.
- **Idle close.** A steered connection closes after 30 s with no streams, and opens again when a call for its core comes. The ordinary connection keeps the endpoint's `idle_timeout`.
- **How many.** `Endpoint::max_connections_per_address` applies per address, and per core for steered connections: each server core is its own target, every extra connection to core `K` also sends `CONNECT core-K`, and an extra one opens only when every connection to that core is at the server's stream limit.
- **Proxies.** Steered connections follow the endpoint's settings, its proxy included: `CONNECT core-K` goes inside the tunnel.
- **Fallbacks.** These calls go on the ordinary connection, and the server hops them if needed:
  - the channel has no `route_by`;
  - the router said `Here` or `Reject`;
  - no hint is cached for the key yet;
  - the steered connection is still opening;
  - its core is backed off: a steered connection that failed backs its core off, as any connection is;
  - the server answered that it has no such core (`X-Core-Id` names another);
  - the steered connection broke before the call was sent.
- **Wait-for-ready.** A call never waits on a steered connection. If its core's connection isn't up, the call goes on the ordinary connection, and there the service config's wait-for-ready applies as usual, as in gRPC C++. So steering never makes a wait-for-ready call fail fast.
- **One cache per channel.** `CoreAwareChannel` is `!Send`: make one per client core. Each learns on its own, so each takes its own first hop per key; clones share one cache.

Worst case, every client core keeps steered connections to every core of every server:

```
client cores × servers × server cores × connections per core
```

For example, 8 client cores, 3 servers of 16 cores and 1 connection per core make 384 steered connections, plus one ordinary connection per client core and server. The idle close keeps the real number to the cores in use.

```mermaid
flowchart LR
    c["CoreAwareChannel"] -- "1: call for key 7, ordinary connection" --> s["any core"]
    s -- "hop" --> k["core 3"]
    k -- "response, compio-owner-core: 3" --> c
    c -- "2: CONNECT core-3, then key 7 again" --> k
    c -. "no key, no hint, core down" .-> s
```

## What happens on a wrong core

The accepting core runs the router, then the placement, and hands the call, unread, to the owner core. The owner runs it through its own observer, interceptors and handler, with the same deadline and flow control as a call it accepted. The connection stays where it was: the accepting core passes the call's frames on.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Core 1 accepts
    participant O as Core 2 owner
    C->>A: HEADERS with shard-id 7
    A->>A: router: key 7, placement: core 2
    A->>O: hand-off: call head and stream
    O->>O: lookup again, observer, interceptors, handler
    C->>A: DATA request message
    A-->>O: request frames passed on
    O-->>A: headers with compio-owner-core: 2, messages, trailers
    A-->>C: on the same HTTP/2 stream and connection
```

Ownership is checked when a call arrives on a core, not while it runs. The owner core runs `lookup` again; if the key isn't its own (it moved, or a copy was stale), it bounces the call back:

```mermaid
sequenceDiagram
    participant A as Core 0 accepts
    participant S as Core 1 stale owner
    participant N as Core 2 new owner
    A->>A: lookup(key) says core 1
    A->>S: hand-off 1
    S->>S: lookup(key) says core 2, not me
    S->>A: give the call back, unread
    A->>A: look the owner up again: core 2
    A->>N: hand-off 2
    N->>N: owns the key, runs the call
    Note over A,N: after 4 hand-offs the call fails with Unavailable
```

- A core that doesn't own the key gives the call back to the accepting core, never sideways.
- At most 4 hand-offs per call. Then the accepting core answers `Unavailable` ("the owner of the call's route key kept moving") as a Trailers-Only response; the handler never ran.
- The owner core has stopped serving, or no server serves it: `Unavailable`. An owner that hasn't started yet: the call waits for it.
- A placement naming a core outside the group: `Internal`.
- `Unavailable` is retryable. A call that still hops on a steered connection (the key moved, the server restarted, the entry was evicted) is expected and fixes itself through the hint.

## Counting calls that still hop

A call that hops costs CPU and latency on two cores. Some hops are expected: a client without `CoreAwareChannel`, a key's first call, a key that moved, a restart, an evicted cache entry. Each corrects itself through the hint. A steady rate of hops means clients that don't steer, or a placement that keeps moving keys.

The server's observer sees whether each call was handed off: `CallInfo::is_handed_off()`, on the owner core.

```rust
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::Status;

/// Counts the calls this core ran for another core.
#[derive(Clone, Default)]
struct Hops(Rc<Cell<u64>>);

struct Untracked;

impl CallSpan for Untracked {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Hops {
    type Span = Untracked;

    fn on_start(&self, call: &CallInfo<'_>) -> Untracked {
        if call.is_handed_off() {
            self.0.set(self.0.get() + 1);
        }
        Untracked
    }
}

// Per core: Server::builder().core(&core).route_by(..).observer(hops.clone())
```

## HTTP/3

The hop and the hint work on HTTP/3 as on HTTP/2: an HTTP/3 call is handed to its owner core, and its response carries `compio-owner-core`.

`CONNECT` can't come before QUIC, so HTTP/3 steers by connection ID. The server's connection IDs name their core, and on Linux a classic BPF program on the per-core UDP sockets sends each datagram to the core its ID names (no privileges needed). That also keeps a connection on its core when the client's address changes (NAT rebinding). The format is in [wire.md](wire.md).

- **Server:** `PerCore::new(cores).serve_http3(addr, factory)` serves h2 and HTTP/3 on every core, on one port, with steering on by default (`Server::http3_steering(false)` turns it off). For your own threads, `bind_http3_per_core(addr, cores)` gives the sockets in core order with the program attached. UDP sockets you bind yourself get no steering. Without the program (other systems, a failed attach), datagrams are hashed as usual and calls hop.
- **Client:** on an endpoint with `.http3(true)`, the channel opens the connection to core `K` with an initial connection ID naming `K` (`0x47`, `K` as a big-endian `u16`, 5 random bytes). The server's handshake then hands out IDs that name `K`.
- Cores 65,536 and above can't be named in a connection ID; their calls hop.
- HTTP/3 has no `X-Core-Id` reply. If hints keep naming core `K` on a connection steered to `K` (the server couldn't steer it), the channel stops steering to that core, and its calls hop.
- Wait-for-ready, the idle close and the connection limit work as on HTTP/2.

## Other languages

Go, Java and Node clients can steer with their stock gRPC libraries, without a fork. [wire.md](wire.md) specifies the hint and `CONNECT core-K`.

Stock gRPC clients (Go, Java, Node): [generic-clients.md](generic-clients.md)

A client that does none of it still works, through the hop.

## Limits

- **Header keys only.** No routing on the message body.
- **Ownership is checked on arrival.** A running call (a long stream) stays on the core it started on, even if its key moves.
- **One server per channel.** A `CoreAwareChannel` steers between the cores of the server its endpoint names. Which server holds a key is the application's choice.
- **Steering needs TCP or UDP:** `CONNECT core-K` on HTTP/2 over TCP, the connection ID on HTTP/3. Unix sockets, in-process listeners and custom connectors get the hop and the hint, not steering.
- **At most 1,024 server cores** get steered connections from one channel, on either transport; calls for other cores take the ordinary connection. On HTTP/3, cores 65,536 and above can't be steered at all.
- **Steering is a speed-up, never required.** A steered connection that fails (a refused `CONNECT`, a proxy that refuses the tunnel) sends its calls to the ordinary connection, and one to a core out of range is served where it lands. Either way the calls hop.

## Removed in 0.8

| 0.7 | 0.8 |
|---|---|
| Core ports (`ListenerOptions::core_port`) | One port; `CONNECT core-K` picks the core |
| The `grpc_compio.v1.Placement` service and the `grpc-compio-placement` stamp | The `compio-owner-core` hint |
| `HashPlacement`, `BucketPlacement` and their test vectors | Your own `Placement`; [`src/lib.rs`](src/lib.rs) has a hash and a table to copy |
| `Placement::core_of(key) -> Option<CoreId>` | `lookup(key) -> Lookup` and, on a miss, `resolve(key)` |
| `route_by(placement, fn -> Option<u64>)` | `route_by(placement, router)`, the router answering `Route::Key`, `Here` or `Reject` |
| `core_group(&group, CoreId)`, the public `CoreGroup` and its inboxes | `.core(&core)` with the `Core` that `PerCore::serve` passes (`Core::group(n)` for cores you run yourself) |
| `CoreAwareChannel::new(endpoint, key_fn)`, `.connections_per_core(n)`, `core_of(key)`, `ready()` fetching the placement | `CoreAwareChannel::new(endpoint).route_by(router)`, `Endpoint::max_connections_per_address` per core, `cached_core(key)` |

## See also

- [wire.md](wire.md): the hint and `CONNECT core-K` on the wire.
- [generic-clients.md](generic-clients.md): steering stock Go, Java and Node gRPC clients with `CONNECT core-K`.
- [architecture](../architecture/SKILL.md): cores, the life of a call, flow control.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): both run on the owner core.
- API: [`grpc_compio::routing`](https://docs.rs/grpc-compio/latest/grpc_compio/routing/), [`CoreAwareChannel`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.CoreAwareChannel.html).
