---
name: slot-routing
description: Run each call on the slot that owns its key (a shard, a tenant) with Server::route_by and your own Router and Placement, learn the owner from the compio-owner-slot hint, and send calls straight to it with SlotAwareChannel. Use when per-slot state is split by a header key and calls must reach the key's slot.
---

# Slot routing

A thread-per-core service can keep each piece of state (a shard, a tenant) on one slot. Slot routing runs every call on the slot that owns its key, whichever slot accepted its connection.

Everything is in `grpc_compio::routing`.

## When to use it

- **Use it** when state is split by a key that every call carries in its headers, and each part lives on one slot in a plain `RefCell`: a store with a shard per slot, a tenant per slot, a session cache keyed by user.
- **Don't** when the service is stateless, or its state is `Send + Sync` and shared by every slot: the default already runs each call where it arrives, with no hop ([shared state](#shared-state-without-routing)).
- **Don't** when the key is only in the message body: the router runs before the body is read. Put the key in a header.

## What it is

A **slot** is one compio runtime (one OS thread, many tasks) in a group of `N`, numbered `0..N`. Its state is only touched on its thread; other slots reach it through its inbox, which slot routing uses to hand calls on. `PerSlot` makes one OS thread per slot, once, at server start; under compio-sim a slot is a simulated core.

Every server has a router. The default one keeps every call on the slot that accepted it: no hop, no hint, no steering, as in plain gRPC. Hello world stays `Server::builder().add_service(..).serve(addr)`.

`route_by(placement, router)` replaces the default with your own pair. You say **where**:

- a **`Router`** finds the key a call is for, from its `RouteRequest`: the service (`req.service()`, `acme.v1.Admin` of `/acme.v1.Admin/AddNode`), the method path, the authority and the request metadata. It sees headers only, before any of the body is read: a key carried only in the request message can't be routed on, so clients send it as metadata too;
- a **`Placement`** says which slot owns that key.

grpc-compio does **how**. Once `route_by` is set:

- **The hop.** A call that arrives on the wrong slot is handed, unread, to its owner slot.
- **The hint.** The response names the owner slot in a `compio-owner-slot` header.
- **Steering.** A client that learned the hint can open a connection that is served on the owner slot, so later calls need no hop.

Any client works with a routed server: one that ignores the hint still gets every call answered, through the hop. A wrong guess anywhere costs speed, never correctness: the server always checks the owner again.

## A routed server

Each slot builds its own server. `PerSlot::serve` passes each slot's closure its `Slot`. `.slot(&slot)` joins the server to the other slots, and `.route_by` routes by the `shard-id` header:

```rust
use std::cell::RefCell;
use std::collections::HashMap;

use grpc_compio::routing::{Slot, SlotId, Lookup, Placement, Route, RouteKey, RouteRequest};
use grpc_compio::server::{PerSlot, Server};
use grpc_compio::{Request, Response, Status};

pub mod kv {
    grpc_compio::include_proto!("kv");
}
use kv::store_server::{Store, StoreServer};
use kv::{GetReply, GetRequest};

/// The shards this slot owns: a plain `RefCell`, only this slot touches it.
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
fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match metadata.get("shard-id").and_then(|v| v.to_str().ok()) {
        None => Route::Here, // no key: run where it arrived
        Some(id) => match id.parse::<u64>() {
            Ok(id) => Route::Key(RouteKey::from(id)),
            Err(_) => Route::Reject(Status::invalid_argument("bad shard-id")),
        },
    }
}

/// The placement: shard `k` lives on slot `k % slots`.
#[derive(Clone)]
struct Modulo(u32);

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Slot(SlotId::new((key.get() % u64::from(self.0)) as u32))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::]:50051".parse()?;
    // PerSlot gives each server its slot (Server::slot).
    let server = PerSlot::new(4).serve(move |slot: Slot| {
        [Server::builder()
            .listen(addr)
            .route_by(Modulo(slot.count()), by_shard)
            .add_service(StoreServer::new(Shards::default()))]
    })?;
    server.join()?;
    Ok(())
}
```

- `Route::Here` runs the call on the accepting slot without asking the placement. `Route::Reject(status)` answers with `status` there, and the handler doesn't run. `Route::Bridge` sends it to another server in the process ([below](#a-bridge-to-another-server)).
- `RouteKey` is a `u64`: `RouteKey::from(7)`, or `RouteKey::from_bytes(b"tenant-a")` for strings (XXH3-64, seed 0).
- `PerSlot` gives every server it runs its slot. To run the slots yourself (your own threads, or a compio-sim test), make them with `Slot::group(n)` and give each server one with `.slot(&slot)`; `route_by` without a slot is a setup mistake that every `serve*` method returns as `transport::Error::Config` before it binds anything.
- One slot has one server per port: it takes that port's hand-offs and steered connections. A second server on a `Slot` and port that another server serves fails with `transport::Error::Config` ("slot N of this group already has a server on port P"), before it binds anything, and the first keeps serving. Once a server stops, a new server can serve as its slot (a restart works, hand-offs included). Several ports on one slot: [below](#several-ports-on-one-slot).
- The example crate in this folder ([`src/lib.rs`](src/lib.rs)) has two placements to copy: `HashPlacement`, a hash of the key over the slots, and `TablePlacement`, which puts each new key on the slot with the fewest keys. Its [tests](tests/routing.rs) serve both end to end.

## The `Placement` trait

```rust
pub trait Placement: Clone + 'static {
    fn lookup(&self, key: RouteKey) -> Lookup;
    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> { /* None */ }
}
pub enum Lookup { Slot(SlotId), Here, Miss }
```

- **`lookup` is sync and runs on every routed call**, on the slot the call is on. It reads that slot's own copy (each slot has its own clone, so no `Send` and no locks), and must never wait.
- **`Lookup::Here`** runs the call where it is: the key has no owner (yet).
- **`resolve` is async and runs only after `Lookup::Miss`.** It can take a lock, ask a control thread or a remote service, or place the key now. `None` runs the call where it is. The default answers `None` at once, so a placement that never misses (a hash) doesn't write it.
- **"Missing" covers every case that needs a wait:** a key seen for the first time, and a key that moved or was deleted. The old owner no longer has it, gives the call back, and the accepting slot asks again.
- **Remember what you resolve.** Store the answer in the slot's copy, so the next call for the key is a plain `lookup`. `TablePlacement` in the example crate shows how.

Which to pick:

| Placement | Suits | Trade-off |
|---|---|---|
| Table (least loaded) | A bounded set of long-lived keys: shards, tenants | Exact balance. One `resolve` per key per slot. |
| Hash | Many keys, or short-lived ones | Never misses, no shared state. Uneven with few keys per slot: 8 keys on 8 slots leave about 2.7 slots idle, and the busiest has 2.6 times its share. |

Routed calls cross slots, so where the slots run matters. On a machine with several NUMA nodes a hop is cheaper within a node: pin the slots with `PerSlot::new(n).slot_placement(SlotPlacement::Pack)`, and give the slots that `route_by` sends control work to CPUs of their own with `SlotPlacement::Explicit` ([server](../server/SKILL.md#pinning-slots-to-cpus)). Don't confuse the two: a `Placement` says which slot owns a key, a `SlotPlacement` which CPU runs a slot.

## Shared state without routing

You don't need `route_by` to share state between slots. With the default router, a call runs on the slot that accepted its connection, so give every slot the same state: create it once, outside the per-slot closure, and clone it into each slot's service.

```rust
let shared = Arc::new(RwLock::new(HashMap::new())); // or Mutex, or a concurrent map
let server = PerSlot::new(4).serve(move |_slot| {
    [Server::builder()
        .listen(addr)
        .add_service(StoreServer::new(Store { map: shared.clone() }))]
})?;
```

Use `route_by` when the state is large or hot and splits by a header key, so each slot can keep its part in a plain `RefCell`.

## The hint: `compio-owner-slot`

```
compio-owner-slot: 3
```

A routed server tells the client which slot owns the call's key: the slot the placement named, in decimal. Nothing else (no key, no version, no slot count).

- **When:** on every call that has an owner slot and didn't arrive on a connection steered to that slot. A call that landed right carries nothing.
- **Where:** in the response headers. When the response is Trailers-Only (an error before any message), it is in that single header block. At most once per response. The handler's own response metadata is untouched.
- **Timing:** it comes with the response headers: with the reply of a unary call, with the first message of a stream. A quiet stream delivers it late; that's fine, since the hint is for the next call.
- Old clients ignore it.

## Calling with `SlotAwareChannel`

```rust
use grpc_compio::client::{SlotAwareChannel, Endpoint};

let channel = SlotAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"))
    .route_by(by_shard)       // the same Router as the server's
    .hint_memory(8 << 20);    // optional: the hint cache's memory budget (default 8 MiB)
let mut client = StoreClient::new(channel.clone());

let mut request = Request::new(GetRequest { shard: 7 });
request.metadata_mut().insert("shard-id", "7".parse()?); // the key is written once
let reply = client.get(request).await?;
```

- **The same router.** The channel runs your `Router` on each outgoing call's path and headers to find its key; there `req.authority()` is the endpoint's authority. It never sees the server's placement, and the server never trusts the client's choice.
- **The hint cache.** `RouteKey → slot`, an LRU in memory, bounded by `hint_memory(bytes)`: each key counts as 128 bytes (measured at 85 to 115), so the default 8 MiB remembers 65,536 keys, per channel. Written from `compio-owner-slot`, keyed by the key the channel found before sending; a newer hint overwrites an older one. A missing or stale entry costs one hop, whose hint corrects it.
- **Steered connections.** For a key whose slot `K` is cached, the call goes on a connection steered to `K`, which the server serves on slot `K`: over HTTP/2, a TCP connection to the server's port that starts with `CONNECT slot-K` before TLS and HTTP/2 ([wire.md](wire.md)); over HTTP/3, a QUIC connection whose connection ID names `K` ([HTTP/3](#http3)). If none is open yet, the channel opens one in the background and sends this call on the ordinary connection meanwhile.
- **Idle close.** A steered connection closes after 30 s with no streams, and opens again when a call for its slot comes. The ordinary connection keeps the endpoint's `idle_timeout`.
- **How many.** `Endpoint::max_connections_per_address` applies per address, and per slot for steered connections: each server slot is its own target, every extra connection to slot `K` also sends `CONNECT slot-K`, and an extra one opens only when every connection to that slot is at the server's stream limit.
- **Proxies.** Steered connections follow the endpoint's settings, its proxy included: `CONNECT slot-K` goes inside the tunnel.
- **Fallbacks.** These calls go on the ordinary connection, and the server hops them if needed:
  - the channel has no `route_by`;
  - the router said `Here`, `Reject` or `Bridge`;
  - no hint is cached for the key yet;
  - the steered connection is still opening;
  - its slot is backed off: a steered connection that failed backs its slot off, as any connection is;
  - the server answered that it has no such slot (`X-Slot-Id` names another);
  - the steered connection broke before the call was sent.
- **Wait-for-ready.** A call never waits on a steered connection. If its slot's connection isn't up, the call goes on the ordinary connection, and there the service config's wait-for-ready applies as usual, as in gRPC C++. So steering never makes a wait-for-ready call fail fast.
- **One cache per channel.** `SlotAwareChannel` is `!Send`: make one per client slot. Each learns on its own, so each takes its own first hop per key; clones share one cache.

Worst case, every client slot keeps steered connections to every slot of every server:

```
client slots × servers × server slots × connections per slot
```

For example, 8 client slots, 3 servers of 16 slots and 1 connection per slot make 384 steered connections, plus one ordinary connection per client slot and server. The idle close keeps the real number to the slots in use.

```mermaid
flowchart LR
    c["SlotAwareChannel"] -- "1: call for key 7, ordinary connection" --> s["any slot"]
    s -- "hop" --> k["slot 3"]
    k -- "response, compio-owner-slot: 3" --> c
    c -- "2: CONNECT slot-3, then key 7 again" --> k
    c -. "no key, no hint, slot down" .-> s
```

## What happens on a wrong slot

The accepting slot runs the router, then the placement, and hands the call, unread, to the owner slot. The owner runs it through its own observer, interceptors and handler, with the same deadline and flow control as a call it accepted. The connection stays where it was: the accepting slot passes the call's frames on.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Slot 1 accepts
    participant O as Slot 2 owner
    C->>A: HEADERS with shard-id 7
    A->>A: router: key 7, placement: slot 2
    A->>O: hand-off: call head and stream
    O->>O: lookup again, observer, interceptors, handler
    C->>A: DATA request message
    A-->>O: request frames passed on
    O-->>A: headers with compio-owner-slot: 2, messages, trailers
    A-->>C: on the same HTTP/2 stream and connection
```

Ownership is checked when a call arrives on a slot, not while it runs. The owner slot runs `lookup` again; if the key isn't its own (it moved, or a copy was stale), it bounces the call back:

```mermaid
sequenceDiagram
    participant A as Slot 0 accepts
    participant S as Slot 1 stale owner
    participant N as Slot 2 new owner
    A->>A: lookup(key) says slot 1
    A->>S: hand-off 1
    S->>S: lookup(key) says slot 2, not me
    S->>A: give the call back, unread
    A->>A: look the owner up again: slot 2
    A->>N: hand-off 2
    N->>N: owns the key, runs the call
    Note over A,N: after 4 hand-offs the call fails with Unavailable
```

- A slot that doesn't own the key gives the call back to the accepting slot, never sideways.
- At most 4 hand-offs per call. Then the accepting slot answers `Unavailable` ("the owner of the call's route key kept moving") as a Trailers-Only response; the handler never ran.
- The owner slot has stopped serving, or no server serves it: `Unavailable`. An owner that hasn't started yet: the call waits for it.
- A placement naming a slot outside the group: `Internal`.
- `Unavailable` is retryable. A call that still hops on a steered connection (the key moved, the server restarted, the entry was evicted) is expected and fixes itself through the hint.

## Counting calls that still hop

A call that hops costs CPU and latency on two slots. Some hops are expected: a client without `SlotAwareChannel`, a key's first call, a key that moved, a restart, an evicted cache entry. Each corrects itself through the hint. A steady rate of hops means clients that don't steer, or a placement that keeps moving keys.

The server's observer sees whether each call was handed off: `CallInfo::is_handed_off()`, on the owner slot.

```rust
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::Status;

/// Counts the calls this slot ran for another slot.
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

// Per slot: Server::builder().slot(&slot).route_by(..).observer(hops.clone())
```

## HTTP/3

The hop and the hint work on HTTP/3 as on HTTP/2: an HTTP/3 call is handed to its owner slot, and its response carries `compio-owner-slot`.

`CONNECT` can't come before QUIC, so HTTP/3 steers by connection ID. The server's connection IDs name their slot, and on Linux a classic BPF program on the per-slot UDP sockets sends each datagram to the slot its ID names (no privileges needed). That also keeps a connection on its slot when the client's address changes (NAT rebinding). The format is in [wire.md](wire.md).

- **Server:** a `PerSlot` server with `.http3(true)` (and a `tls_config`) serves h2 and HTTP/3 on every slot, on its `listen` port, with steering on by default (`Server::http3_steering(false)` turns it off). Each server's UDP sockets carry their own program, so several HTTP/3 servers on a slot keep their datagrams apart. For your own threads, `bind_http3_per_slot(addr, slots)` gives the sockets in slot order with the program attached. UDP sockets you bind yourself get no steering. Without the program (other systems, a failed attach), datagrams are hashed as usual and calls hop.
- **Client:** on an endpoint with `.http3(true)`, the channel opens the connection to slot `K` with an initial connection ID naming `K` (`0x47`, `K` as a big-endian `u16`, 5 random bytes). The server's handshake then hands out IDs that name `K`.
- Slots 65,536 and above can't be named in a connection ID; their calls hop.
- HTTP/3 has no `X-Slot-Id` reply. If hints keep naming slot `K` on a connection steered to `K` (the server couldn't steer it), the channel stops steering to that slot, and its calls hop.
- Wait-for-ready, the idle close and the connection limit work as on HTTP/2.

## Other languages

Go, Java and Node clients can steer with their stock gRPC libraries, without a fork. [wire.md](wire.md) specifies the hint and `CONNECT slot-K`.

Stock gRPC clients (Go, Java, Node): [generic-clients.md](generic-clients.md)

A client that does none of it still works, through the hop.

## Limits

- **Header keys only.** No routing on the message body.
- **Ownership is checked on arrival.** A running call (a long stream) stays on the slot it started on, even if its key moves.
- **One server per channel.** A `SlotAwareChannel` steers between the slots of the server its endpoint names. Which server holds a key is the application's choice.
- **Steering needs TCP or UDP:** `CONNECT slot-K` on HTTP/2 over TCP, the connection ID on HTTP/3. Unix sockets, in-process listeners and custom connectors get the hop and the hint, not steering.
- **At most 1,024 server slots** get steered connections from one channel, on either transport; calls for other slots take the ordinary connection. On HTTP/3, slots 65,536 and above can't be steered at all.
- **Your own runtimes need room for remote wakes.** A call that runs on another slot (a hop, or across a bridge) wakes tasks of the slot holding its connection, from its own thread. The runtimes grpc-compio starts (`PerSlot`) leave room for 65,536 such wakes. If you build a slot's runtime yourself (`Slot::group` on your own threads, or a bridge's far end), set `RuntimeBuilder::sync_queue_size(65_536)`: with compio's default of 64, a full queue can deadlock two slots under load.
- **Steering is a speed-up, never required.** A steered connection that fails (a refused `CONNECT`, a proxy that refuses the tunnel) sends its calls to the ordinary connection, and one to a slot out of range is served where it lands. Either way the calls hop.

## Several ports on one slot

A slot can serve several servers, one per port: say a public port for clients and an internal port for the servers' own traffic (replication, coordination). Both run on the slot's thread, so they share the slot's state in an `Rc<RefCell<..>>` with no locks.

```rust
let server = PerSlot::new(n).serve(move |slot| {
    let shards = Rc::new(RefCell::new(Shards::default())); // this slot's state
    [
        Server::builder().listen(public_addr)
            .route_by(placement.clone(), by_shard)
            .add_service(PublicServer::new(Public::new(shards.clone()))),
        Server::builder().listen(internal_addr)
            .route_by(placement.clone(), by_shard)
            .add_service(InternalServer::new(Internal::new(shards))),
    ]
})?;
let [public, internal] = server.local_addrs() else { unreachable!() };
```

- **Each port is a lane.** A call handed to another slot, or a connection steered there with `CONNECT slot-K`, goes to that slot's server on the **same port**: a public call never reaches the internal server's services, and the other way round. When the owner slot has no server on that port, the call ends `Unavailable` (a steered connection is closed).
- **One server per slot keeps the old behaviour.** Only when both slots have a single server does a hand-off go to the other slot's one server whatever its port (slots you run yourself, each on its own port, hand off as they always did). With several servers on a slot, it is strict per port.
- **Every slot returns the same addresses**, in any order (port-0 servers are told apart by their order, so keep it). `local_addrs()` lists each server's address in the closure's order. Nothing serves until every slot is ready.
- **Mutation is safe** for the same reason as with one server: every call of a slot runs on its one thread, and a stretch between two `.await`s runs alone. Never hold a `RefCell` borrow across an `.await`, and re-check what matters (a term, leadership) after each one.
- **Stopping:** each server of a slot is its own task. One that fails leaves the others serving, and the slot takes hand-offs while any of its servers runs.

The example crate's [`tests/several_ports.rs`](tests/several_ports.rs) runs this end to end: two ports, one counter per slot, calls from both ports.

## A bridge to another server

Cluster-wide work (membership, assignment, admin) is best served by a control group of its own: a second `PerSlot` with its own port and its own CPUs, apart from the data group that owns the shards. Give the two groups **disjoint** `SlotPlacement::Explicit` CPU lists: `Pack` and `Spread` can't leave another group's CPUs out, and grpc-compio doesn't check two groups for overlap. A control slot inside the data group isn't recommended.

When control methods move to the control port, clients that still call them on the data port can keep working through a **bridge**: the data port's router sends those calls across, unread, to the control server, with no network hop.

```rust
let link = ServerBridge::new().label("data-to-control");

// The data port, on every data slot: control calls cross the bridge.
let data = PerSlot::new(n).slot_placement(SlotPlacement::Explicit(data_cpus)).serve({
    let link = link.clone();
    move |slot| [Server::builder().listen(data_addr)
        .route_by(placement.clone(), |req: &RouteRequest| match req.service() {
            "acme.control.v1.Admin" => Route::Bridge,
            _ => Route::Key(shard_of(req.metadata())),
        })
        .bridge(&link)
        .add_service(DataServer::new(Data::new(&slot)))]
})?;

// The control port, on its own slot.
let control = PerSlot::new(1).slot_placement(SlotPlacement::Explicit(control_cpus)).serve(
    move |slot| [Server::builder().listen(control_addr)
        .bridge(&link)
        .add_service(AdminServer::new(Admin::new(&slot)))],
)?;
```

- **Two ends.** A bridge joins exactly two ends: every slot's server of one port is one end (give each the same `ServerBridge`), and the other server is the other. A third, `.bridge()` twice on one server, or a bridge on a server without a slot is `transport::Error::Config` before it serves.
- **The far end routes.** A call that crosses is routed by the other server's own `route_by` (or runs on its slot, without one), with the same deadline and flow control. It keeps the connection it arrived on: on the other server, `req.local_addr()` is the port it was called on (the data port) and `req.remote_addr()` the client that called it. Authorization checks `req.local_addr()` against the control port to tell a call that crossed from one made on the control port. Its response names no owner slot, and the crossing counts as one of its few hand-offs.
- **Never stuck.** Until the other end's first server starts, a call waits for it at most 1 second (never past its deadline or the server's shutdown), then fails `Unavailable`. Once the other end has stopped, calls fail `Unavailable` at once, and so do calls that were crossing. `Route::Bridge` on a server without a bridge, over HTTP/3 (its streams can't leave their thread), or for a call that crossed already fails `Unavailable` too.
- **The label** (`ServerBridge::new().label("data-to-control")`) names the bridge in log lines and error messages, for people reading them; nothing looks it up, and calls don't carry it.
- **Stopping:** stop the data end first, then the control end, so the calls that crossed finish.
- **A migration aid.** It costs a hand-off to another thread per call, like a hop between slots; clients should move to the control port.

## Moving a key between slots

A key (a shard, a tenant) can change slots while the server runs, with `Placement` alone. Carry each step to every slot over your application's own channel between slots (a queue per slot that the slot drains on its runtime):

1. **Fence:** every slot's copy answers `Lookup::Miss` for the key, so its new calls wait in `resolve`, their deadlines still running; other keys go on.
2. **Move the state:** the old owner takes the key's state out and sends it, as a `Send` value, to the new owner.
3. **Flip:** every slot's copy names the new owner, and the waiting `resolve`s return it: the held calls are handed there.

A copy a step behind costs a call one hop, never a wrong slot, and the response's `compio-owner-slot` corrects a `SlotAwareChannel`. A slot that never gets the flip bounces the key's calls until they fail `Unavailable`. Streams that held the old state should end (for example with `Unavailable`), so their clients call again. An application that knows each key's slot from a table of its own can send calls straight there with `SlotAwareChannel::to_slot(slot)`.

## Removed in 0.8

Before 0.11 these were "core" names (`Core`, `CoreId`, `PerCore`, `CoreAwareChannel`, `compio-owner-core`, `CONNECT core-K`); the right column uses the current ones.

| 0.7 | Now |
|---|---|
| Core ports (`ListenerOptions::core_port`) | One port; `CONNECT slot-K` picks the slot |
| The `grpc_compio.v1.Placement` service and the `grpc-compio-placement` stamp | The `compio-owner-slot` hint |
| `HashPlacement`, `BucketPlacement` and their test vectors | Your own `Placement`; [`src/lib.rs`](src/lib.rs) has a hash and a table to copy |
| `Placement::core_of(key) -> Option<CoreId>` | `lookup(key) -> Lookup` and, on a miss, `resolve(key)` |
| `route_by(placement, fn -> Option<u64>)` | `route_by(placement, router)`, the router answering `Route::Key`, `Here` or `Reject` |
| (0.10) `Router::route(&self, path: &str, metadata: &MetadataMap)` and closures over `(&str, &MetadataMap)` | `Router::route(&self, req: &RouteRequest)` and closures over `&RouteRequest`, reading `req.service()`, `req.path()`, `req.authority()` and `req.metadata()` |
| `core_group(&group, CoreId)`, the public `CoreGroup` and its inboxes | `.slot(&slot)` with the `Slot` that `PerSlot::serve` passes (`Slot::group(n)` for slots you run yourself) |
| `CoreAwareChannel::new(endpoint, key_fn)`, `.connections_per_core(n)`, `core_of(key)`, `ready()` fetching the placement | `SlotAwareChannel::new(endpoint).route_by(router)`, `Endpoint::max_connections_per_address` per slot |

## See also

- [wire.md](wire.md): the hint and `CONNECT slot-K` on the wire.
- [generic-clients.md](generic-clients.md): steering stock Go, Java and Node gRPC clients with `CONNECT slot-K`.
- [architecture](../architecture/SKILL.md): slots, the life of a call, flow control.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): both run on the owner slot.
- API: [`grpc_compio::routing`](https://docs.rs/grpc-compio/latest/grpc_compio/routing/), [`SlotAwareChannel`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.SlotAwareChannel.html).
