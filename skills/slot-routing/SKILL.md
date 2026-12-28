---
name: slot-routing
description: Run each call on the slot that owns its key (a shard, a tenant) with Server::route_by and your own Router and Placement, learn the owner from the compio-owner-slot hint, and send calls straight to it with SlotAwareChannel. Redirect or forward calls whose key another server owns (Lookup::Remote, SlotAwareChannel::seeds, Server::remote_calls). Use when per-slot state is split by a key (in a header, or only in the request message) and calls must reach the key's slot.
---

# Slot routing

A thread-per-core service can keep each piece of state (a shard, a tenant) on one slot. Slot routing runs every call on the slot that owns its key, whichever slot accepted its connection.

Everything is in `grpc_compio::routing`.

## When to use it

- **Use it** when state is split by a key that every call carries, and each part lives on one slot in a plain `RefCell`: a store with a shard per slot, a tenant per slot, a session cache keyed by user. The key is best in a header; a key only in the request message works too ([below](#a-key-in-the-message)).
- **Don't** when the service is stateless, or its state is `Send + Sync` and shared by every slot: the default already runs each call where it arrives, with no hop ([shared state](#shared-state-without-routing)).

## What it is

A **slot** is one compio runtime (one OS thread, many tasks) of `N`, numbered `0..N`. Its state is only touched on its thread; other slots reach it through its inbox, which slot routing uses to hand calls on. `Slots` starts one OS thread per slot; under compio-sim a slot is a simulated core.

Every server has a router. The default one keeps every call on the slot that accepted it: no hop, no hint, no steering, as in plain gRPC. Hello world stays `Server::builder().listen(addr).add_service(..).serve()`.

`route_by(placement, router)` replaces the default with your own pair. You say **where**:

- a **`Router`** finds the key a call is for, from its `RouteRequest`: the service (`req.service()`, `acme.v1.Admin` of `/acme.v1.Admin/AddNode`), the method path, the authority and the request metadata. It sees headers first, before any of the body is read; for a key only in the request message it answers `Route::ReadMessage`, and sees the message on a second ask ([below](#a-key-in-the-message));
- a **`Placement`** says which slot owns that key.

grpc-compio does **how**. Once `route_by` is set:

- **The hop.** A call that arrives on the wrong slot is handed, unread, to its owner slot.
- **The hint.** The response names the owner slot in a `compio-owner-slot` header.
- **Steering.** A client that learned the hint can open a connection that is served on the owner slot, so later calls need no hop.

Any client works with a routed server: one that ignores the hint still gets every call answered, through the hop. A wrong guess anywhere costs speed, never correctness: the server always checks the owner again.

## A routed server

Each slot builds its own server, in the closure given to `Slots::add_server`. `.route_by` routes by the `shard-id` header:

```rust
use std::cell::RefCell;
use std::collections::HashMap;

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{Server, Slots};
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

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::]:50051".parse()?;
    let slots = Slots::new("kv", 4)
        .add_server(move |slot| {
            Server::builder()
                .listen(addr)
                .route_by(Modulo(slot.count()), by_shard)
                .add_service(StoreServer::new(Shards::default()))
        })
        .serve();
    slots.await?;
    Ok(())
}
```

- `Route::Here` runs the call on the accepting slot without asking the placement. `Route::Reject(status)` answers with `status` there, and the handler doesn't run. `Route::Bridge` sends it to another server in the process ([below](#a-bridge-to-another-server)).
- `RouteKey` is a `u64`: `RouteKey::from(7)`, or `RouteKey::from_bytes(b"tenant-a")` for strings (XXH3-64, seed 0).
- **No keys?** `Server::route(router)` takes a router alone, for one that answers `Here`, `Reject` or `Bridge`; a `Route::Key` from it runs where the call arrived.
- Routing needs slots: `route_by` on a server you serve without `Slots` is `transport::Error::Config`, before it binds anything.
- A slot can run several servers, one per port: [below](#several-ports-on-one-slot).
- The example crate in this folder ([`src/lib.rs`](src/lib.rs)) has two placements to copy: `HashPlacement`, a hash of the key over the slots, and `TablePlacement`, which puts each new key on the slot with the fewest keys. Its [tests](tests/routing.rs) serve both end to end.

## A key in the message

Some clients name their key only in the request message, and can't be changed. The router then answers `Route::ReadMessage`: the accepting slot reads the call's first message and asks the router again, with `req.message()` set to its bytes (without the gRPC prefix, decompressed). One router covers both kinds of client, with no redirect of the application's own:

```rust
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use prost::Message;

use kv::GetRequest; // the `kv` module of the example above

fn by_shard(req: &RouteRequest<'_>) -> Route {
    if let Some(id) = req.metadata().get("shard-id") {
        return match id.to_str().ok().and_then(|id| id.parse::<u64>().ok()) {
            Some(id) => Route::Key(RouteKey::from(id)),
            None => Route::Reject(grpc_compio::Status::invalid_argument("bad shard-id")),
        };
    }
    match req.message() {
        None => Route::ReadMessage,                          // read it, then ask again
        Some(_) if req.message_missing() => Route::Here,     // the request had no message
        Some(bytes) => match GetRequest::decode(bytes) {    // the handler's own request type
            Ok(get) => Route::Key(RouteKey::from(get.shard)),
            Err(_) => Route::Reject(grpc_compio::Status::invalid_argument("bad request")),
        },
    }
}
```

- **Nothing changes for the handler.** What was read travels with the call, to the owner slot, back from a stale owner and across a bridge, and the handler reads the message as if nothing had happened. A compressed message isn't decompressed twice. `Placement::resolve` sees `req.message()` too.
- **Decided before the wait.** The authorization policy decides when the read starts: a policy reloaded while the call waits for its message or its placement applies to later calls.
- **Counted while it waits.** What was read counts on the accepting slot's memory budget until the call is placed. A call handed to its owner counts there once its call starts; while it is on its way between slots (queued at the owner, or given back by a stale one) it counts on neither.
- **Checked as the handler would.** The server reads only once the call filter, the server's check (`Server::authenticate`) and the authorization policy let the call through, and only for a `grpc-encoding` the service accepts (`Unimplemented` otherwise). The message meets the service's size limit (`ResourceExhausted`), the slot's memory budget, and the framing rules (`Internal` for one cut off or with an unknown flag). The limit and the encodings come from `Service::request_settings`: generated services report their `max_decoding_message_size` and `accept_compressed`; a hand-written one reports `Grpc::new`'s defaults unless it overrides the method.
- **The wait is bounded** by the call's deadline (`DeadlineExceeded`), or for a call without one by the server's handshake timeout (`Server::handshake_timeout`; `Cancelled`). That timeout is 120 s unless set, and `None` keeps the default, so the wait is always bounded; `Duration::MAX` makes it unbounded in effect. The wait also ends with a client reset and the server's shutdown. A client that never sends holds only its own call, and only that long. While it waits, the call counts as a running call on the slot (`LoadShed::concurrency_limit`), and what was read counts on the slot's memory budget until the call is placed.
- **Flow control:** the read waits for the first message as a handler waiting for one does: its bytes go back to the client's window as they arrive, so it arrives whole however large it is, and reads waiting on one connection never hold its window between them. Bytes past the first message are held until the handler takes them, as for any call.
- **Empty or missing:** a request that ends without a message gives an empty `message()`, as an empty message does (a message with every field at its default encodes to no bytes); `message_missing()` tells them apart.
- **Streams:** the first message routes the whole stream.
- **Asking twice** (`ReadMessage` again once the message is there) fails the call `Internal`, with a warning in the log.
- **Cost:** calls whose router doesn't ask take the path they took before, with no extra allocation or wrapper around their stream; a call's message deframer is about 40 bytes larger. A call that is read first waits for its first message before it moves, so a header key stays the cheaper choice for clients you control.
- **On a `SlotAwareChannel`**, which routes a call before any message goes out, `ReadMessage` means no key: the call takes the ordinary connection and the server routes it.
- HTTP/2, HTTP/3, and grpc-web over HTTP/2 and HTTP/1.1.
- The example crate's [`by_header_or_message`](src/lib.rs) is this router in general form, with a [test](tests/routing.rs).

## The `Placement` trait

```rust
pub trait Placement: Clone + 'static {
    fn lookup(&self, key: RouteKey) -> Lookup;
    fn resolve(&self, key: RouteKey, req: &RouteRequest<'_>) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> { /* None */ }
}
pub enum Lookup { Slot(SlotId), Here, Miss, Remote(RemoteTarget) }
```

- **`lookup` is sync and runs on every routed call**, on the slot the call is on. It reads that slot's own copy (each slot has its own clone, so no `Send` and no locks), and must never wait.
- **`Lookup::Here`** runs the call where it is: the key has no owner (yet).
- **`Lookup::Remote`** says another server owns the key: the call is redirected or forwarded there ([keys on other servers](#keys-on-other-servers)).
- **`Lookup::Remote`** says another server owns the key: the call is redirected or forwarded there ([keys on other servers](#keys-on-other-servers)).
- **`resolve` is async and runs only after `Lookup::Miss`.** It can take a lock, ask a control thread or a remote service, or place the key now. `None` runs the call where it is. The default answers `None` at once, so a placement that never misses (a hash) doesn't write it.
- **`resolve` sees the call** (`req`, what the router saw), so it can place an unknown key only for calls that may create it, and answer `None` for a `Read`, whose handler then says `NotFound`. The future can't borrow `req`: copy what it needs first. `lookup` doesn't get the call: who owns a key doesn't depend on who asks.
- **"Missing" covers every case that needs a wait:** a key seen for the first time, and a key that moved or was deleted. The old owner no longer has it, gives the call back, and the accepting slot asks again.
- **Remember what you resolve.** Store the answer in the slot's copy, so the next call for the key is a plain `lookup`. `TablePlacement` in the example crate shows how.

Which to pick:

| Placement | Suits | Trade-off |
|---|---|---|
| Table (least loaded) | A bounded set of long-lived keys: shards, tenants | Exact balance. One `resolve` per key per slot. |
| Hash | Many keys, or short-lived ones | Never misses, no shared state. Uneven with few keys per slot: 8 keys on 8 slots leave about 2.7 slots idle, and the busiest has 2.6 times its share. |

Routed calls cross slots, so where the slots run matters. On a machine with several NUMA nodes a hop is cheaper within a node: pin the slots with `Slots::cpus(Cpus::Pack)`, and give the slots that `route_by` sends control work to CPUs of their own with `Cpus::List` ([server](../server/SKILL.md#pinning-slots-to-cpus)). Don't confuse the two: a `Placement` says which slot owns a key, `Cpus` which CPU runs a slot.

## Shared state without routing

You don't need `route_by` to share state between slots. With the default router, a call runs on the slot that accepted its connection, so give every slot the same state: create it once, outside the closure, and clone it into each slot's service.

```rust
let shared = Arc::new(RwLock::new(HashMap::new())); // or Mutex, or a concurrent map
let slots = Slots::new("kv", 4)
    .add_server(move |_slot| {
        Server::builder()
            .listen(addr)
            .add_service(StoreServer::new(Store { map: shared.clone() }))
    })
    .serve();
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
- The owner slot's server has stopped: `Unavailable`. (No server accepts before every slot takes hand-offs, so an owner is never still starting.)
- A placement naming a slot that isn't there: `Internal`.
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

// In the add_server closure: Server::builder().listen(addr).route_by(..).observer(Hops::default())
```

## HTTP/3

The hop and the hint work on HTTP/3 as on HTTP/2: an HTTP/3 call is handed to its owner slot, and its response carries `compio-owner-slot`.

HTTP/1.1 (grpc-web, with `accept_http1`) gets the hop and the hint too: its exchange stays on the slot that accepted the connection, which relays the call to the owner slot, as for HTTP/3. There is no steering on HTTP/1.1. An HTTP/1.1 or HTTP/3 call routed to `Route::Bridge` crosses the bridge the same way: the accepting slot keeps the stream and relays it (since 0.13; before, it was refused `Unavailable`).

`CONNECT` can't come before QUIC, so HTTP/3 steers by connection ID. The server's connection IDs name their slot, and on Linux a classic BPF program on the per-slot UDP sockets sends each datagram to the slot its ID names (no privileges needed). That also keeps a connection on its slot when the client's address changes (NAT rebinding). The format is in [wire.md](wire.md).

- **Server:** a server on `Slots` with `.http3(true)` (and a `tls_config`) serves h2 and HTTP/3 on every slot, on its `listen` port, with steering on by default (`Server::http3_steering(false)` turns it off). Each server's UDP sockets carry their own program, so several HTTP/3 servers on a slot keep their datagrams apart. A UDP socket you bind yourself (`Server::http3_socket`) gets no steering. Without the program (other systems, a failed attach), datagrams are hashed as usual and calls hop.
- **Client:** on an endpoint with `.http3(true)`, the channel opens the connection to slot `K` with an initial connection ID naming `K` (`0x47`, `K` as a big-endian `u16`, 5 random bytes). The server's handshake then hands out IDs that name `K`.
- Slots 65,536 and above can't be named in a connection ID; their calls hop.
- HTTP/3 has no `X-Slot-Id` reply. If hints keep naming slot `K` on a connection steered to `K` (the server couldn't steer it), the channel stops steering to that slot, and its calls hop.
- Wait-for-ready, the idle close and the connection limit work as on HTTP/2.

## Other languages

Go, Java and Node clients can steer with their stock gRPC libraries, without a fork. [wire.md](wire.md) specifies the hint and `CONNECT slot-K`.

Stock gRPC clients (Go, Java, Node): [generic-clients.md](generic-clients.md)

A client that does none of it still works, through the hop.

## Limits

- **The first message only.** A router reads at most the first request message; a key further into a stream can't be routed on.
- **Ownership is checked on arrival.** A running call (a long stream) stays on the slot it started on, even if its key moves.
- **Which server holds a key** is the servers' `Placement`'s answer: a `SlotAwareChannel` learns it from redirects ([keys on other servers](#keys-on-other-servers)), never from an assignment feed of its own.
- **Steering needs TCP or UDP:** `CONNECT slot-K` on HTTP/2 over TCP, the connection ID on HTTP/3. Unix sockets, in-process listeners and custom connectors get the hop and the hint, not steering.
- **At most 1,024 server slots** get steered connections from one channel, on either transport; calls for other slots take the ordinary connection. On HTTP/3, slots 65,536 and above can't be steered at all.
- **Steering is a speed-up, never required.** A steered connection that fails (a refused `CONNECT`, a proxy that refuses the tunnel) sends its calls to the ordinary connection, and one to a slot out of range is served where it lands. Either way the calls hop.

## Several ports on one slot

A slot can run several servers, one per port: say a public port for clients and an internal port for the servers' own traffic (replication, coordination). Both run on the slot's thread, so they can share the slot's state with no locks: a [mailbox](../server/SKILL.md#state-and-messages-a-mailbox) value, through `slot.local()`.

```rust
let slots = Slots::new("kv", n)
    .mailbox(|slot| Shards::new(slot.id())) // this slot's state
    .add_server(move |slot| {
        Server::builder().listen(public_addr)
            .route_by(Modulo(slot.count()), by_shard)
            .add_service(PublicServer::new(Public { slot }))
    })
    .add_server(move |slot| {
        Server::builder().listen(internal_addr)
            .route_by(Modulo(slot.count()), by_shard)
            .add_service(InternalServer::new(Internal { slot }))
    })
    .serve();
```

- **A call stays on its server.** Handed to another slot, or on a connection steered there with `CONNECT slot-K`, it goes to that slot's server from the **same `add_server`**: a public call never reaches the internal server's services, and the other way round. If the owner slot's one has stopped, the call ends `Unavailable` (a steered connection is closed).
- **Every slot serves the same addresses.** Nothing accepts until every slot is ready.
- **Mutation is safe** for the same reason as with one server: every call of a slot runs on its one thread, and a stretch between two `.await`s runs alone. Never hold a `RefCell` borrow across an `.await`, and re-check what matters (a term, leadership) after each one.
- **Stopping:** a shutdown stops the servers in `add_server` order, each on every slot before the next. A server that fails stops the slots.

The example crate's [`tests/several_ports.rs`](tests/several_ports.rs) runs this end to end: two ports, one counter per slot, calls from both ports.

## A bridge to another server

Cluster-wide work (membership, assignment, admin) is best served by a slot of its own, with its own port and CPU, apart from the slots that own the shards ([two sets of slots](../server/SKILL.md#two-sets-of-slots)).

When control methods move to the control port, clients that still call them on the data port can keep working through a **bridge**: the data port's router sends those calls across, unread, to the control server, with no network hop.

```rust
let control_link = ServerBridge::new().label("data-to-control");

// The data port, on every data slot: control calls cross the bridge.
let link = control_link.clone();
let data = Slots::new("data", n)
    .cpus(Cpus::List(data_cpus))
    .add_server(move |slot| {
        Server::builder().listen(data_addr)
            .route_by(Modulo(slot.count()), |req: &RouteRequest| match req.service() {
                "acme.control.v1.Admin" => Route::Bridge,
                _ => Route::Key(shard_of(req.metadata())),
            })
            .bridge(&link)
            .add_service(DataServer::new(Data::new(slot)))
    })
    .serve();

// The control port, on its own slot.
let control = Slot::new("control")
    .cpu(control_cpu)
    .add_server(move |slot| {
        Server::builder().listen(control_addr)
            .bridge(&control_link)
            .add_service(AdminServer::new(Admin::new(slot)))
    })
    .serve();
```

- **No port needed.** A server with a bridge may have no `listen` address: it then takes only the calls that cross to it.
- **Two ends.** A bridge joins exactly two ends: each one server on every slot of its set (give both a clone of the same `ServerBridge`). A third, `.bridge()` twice on one server, or a bridge on a server without `Slots` is `transport::Error::Config`.
- **The far end routes.** A call that crosses is routed by the other server's own `route_by` (or runs on its slot, without one), with the same deadline and flow control. It keeps the connection it arrived on: on the other server, `req.local_addr()` is the port it was called on (the data port) and `req.remote_addr()` the client that called it. Authorization checks `req.local_addr()` against the control port to tell a call that crossed from one made on the control port. Its response names no owner slot, and the crossing counts as one of its few hand-offs.
- **Never stuck.** Until the other end's first server starts, a call waits for it at most 1 second (never past its deadline or the server's shutdown), then fails `Unavailable`. Once the other end has stopped, calls fail `Unavailable` at once, and so do calls that were crossing. `Route::Bridge` on a server without a bridge, or for a call that crossed already, fails `Unavailable` too.
- **Every transport.** HTTP/2 calls cross as they are. An HTTP/3 or HTTP/1.1 stream can't leave the slot that accepted it, so that slot keeps it and relays it, as for a hop; what a `Route::ReadMessage` router read goes along.
- **The label** (`ServerBridge::new().label("data-to-control")`) names the bridge in log lines and error messages, for people reading them; nothing looks it up, and calls don't carry it.
- **Stopping:** stop the data end first, then the control end, so the calls that crossed finish.
- **A migration aid.** It costs a hand-off to another thread per call, like a hop between slots; clients should move to the control port.

## Keys on other servers

A key can live on another server: every server has the assignments, through its own `Placement`, and a client only needs a few seed addresses. A placement says so with `Lookup::Remote(RemoteTarget)`: the server's `host:port`, and optionally the slot there (`with_slot`) and the `KeyRange` the answer covers (`with_range`, half-open), so clients can remember the whole range.

```rust
fn lookup(&self, key: RouteKey) -> Lookup {
    match self.table.owner(key) {
        Owner::Slot(slot) => Lookup::Slot(slot),
        Owner::Server(addr, range) => Lookup::Remote(RemoteTarget::new(addr).with_range(range)),
    }
}
```

The server never runs such a call. It **redirects** it, or **forwards** it (`Server::remote_calls`):

```mermaid
flowchart LR
    c["client"] -- "call for key 7" --> a["server A"]
    a -- "placement: Remote(B)" --> m{"remote_calls"}
    m -- "Redirect, or Auto and the client follows" --> r["UNAVAILABLE + grpc-compio-redirect-to: B"]
    r -. "SlotAwareChannel resends, remembers the range" .-> b["server B"]
    m -- "Forward, or Auto and the client doesn't" --> f["A relays the call to B"]
    f --> b
```

- **A redirect** ends the call `UNAVAILABLE` with the `grpc-compio-redirect-to`, `-slot` and `-range` trailers ([wire.md](wire.md#redirects)). The handler never ran and none of the body was read (not even for `Route::ReadMessage`), so resending is always safe, idempotent or not. `RemoteTarget::from_status` reads the target back. Without `remote_calls`, every such call is redirected.
- **The owner checks again.** The target runs its own placement on the key: a stale range costs another redirect, never a call run by the wrong server.

**Following redirects: `SlotAwareChannel`.**

```rust
let channel = SlotAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"))
    .seeds(["10.0.0.2:50051".parse()?, "10.0.0.3:50051".parse()?])
    .route_by(by_shard)       // the same Router as the servers'
    .max_redirects(3)         // optional, the default
    .range_memory(8 << 20);   // optional: the range cache's budget (default 8 MiB)
```

- **Where a call goes:** to the server its key's range was placed on, else the first seed that answers (the endpoint's server first). Every server's connections take the endpoint's settings with its own address; slot hints and steering work per server, as above.
- **Following:** the channel sends `grpc-compio-redirect: 1`, and on a redirect it remembers the range (or the one key), resends the call to the target, and never shows the app the redirect. At most `max_redirects` per attempt (`0` follows none and doesn't send the header); past that, the redirect reaches the app as the `Unavailable` it is.
- **Streams:** a stream redirected before its first response message is opened again at the target without the app noticing; the request is kept up to the endpoint's `retry_buffer_size`. After a response message, or once the request outgrew that buffer, the stream ends `Unavailable` with the redirect in its trailers, for the app to resume.
- **A dead server** is forgotten: its ranges go back to the seeds, and the call tries the next seed. When none answers, the call fails `Unavailable`.
- **A server lost mid-call** (its connection fails after the call went out, before the response headers: it died, or keep-alive found it cut off) may have run the call, so the call runs again only where something says it may. A call marked idempotent (`Request::set_idempotent(true)`; generated clients mark methods whose proto `idempotency_level` is `NO_SIDE_EFFECTS` or `IDEMPOTENT`) is sent again to another server (a seed, unless the channel knows another server for its key) at once, as a redirect would be, and only once: a second loss fails it `Unavailable`, so one request that crashes its server can't go on to crash others. It needs its whole request kept and counts against `max_redirects`. Any other call fails `Unavailable`. When the service config's retry policy (or hedging) makes another attempt, as the policy decides, that attempt tries the other servers first, and then its own server, which may be back. A server that can't be reached at all doesn't count: nothing was sent, and the call goes on to the next. Nothing is sent again after the response headers. A server that is cut off without closing its connections is found only by keep-alive (`Endpoint::http2_keep_alive_interval`); until then the call waits, up to its deadline.
- **The range cache** is a bounded LRU: each range counts as 128 bytes, so the default 8 MiB remembers 65,536. A forgotten range costs one redirect.
- Redirects are followed only on an endpoint that dials TCP itself (not a Unix socket, in-process listener or connector of your own).

**Forwarding: clients that don't follow redirects.**

```rust
Server::builder().listen(addr)
    .route_by(placement, by_shard)
    .remote_calls(RemoteCalls::Auto) // redirect clients that follow, forward the others
    .forward_endpoint(move |addr| {
        Endpoint::from_shared(format!("https://{addr}"))
            .and_then(|e| e.tls_config(tls.clone()))
            .expect("a host:port makes a URI")
    })
```

- **`RemoteCalls::Redirect`** (the behaviour without the setting), **`Forward`**, or **`Auto`** (the default once set): redirect clients that send `grpc-compio-redirect: 1`, forward the others.
- **The relay.** The slot that holds the call sends it on a channel of its own per target server (steered to the slot the target names), and streams the request and response through unread, piece by piece, for all four call kinds: metadata as it came, the deadline's time left as `grpc-timeout`, and the target's headers, messages and trailers back (without its owner-slot hint). A client that cancels, or a deadline that passes, cancels the call at the target; a target that goes away fails it `Unavailable`. It costs one more network hop per call.
- **`forward_endpoint`** makes the endpoint per target (TLS, timeouts, HTTP/3). The default is plain `http://<addr>` over HTTP/2.
- **Identity.** The target authenticates and authorizes a forwarded call again, with its own `Server::authenticate` and policies; nothing the first server checked is trusted. It sees the client's metadata (a bearer token passes through), but **the forwarding server's mTLS identity, not the client's**: a check of the client's certificate sees the forwarder's. Use tokens, or allow the servers' own identities, when calls may be forwarded.
- **Loop guard.** A forwarded call carries `grpc-compio-forwarded: 1`, and a server never forwards it again: it redirects, and the forwarder passes that redirect back to the client unchanged.

## Moving a key between slots

A key (a shard, a tenant) can change slots while the server runs, with `Placement` alone. Carry each step to every slot as a message to its [mailbox](../server/SKILL.md#state-and-messages-a-mailbox):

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
| `Placement::core_of(key) -> Option<CoreId>` | `lookup(key) -> Lookup` and, on a miss, `resolve(key, req)` |
| `route_by(placement, fn -> Option<u64>)` | `route_by(placement, router)`, the router answering `Route::Key`, `Here` or `Reject` |
| (0.10) `Router::route(&self, path: &str, metadata: &MetadataMap)` and closures over `(&str, &MetadataMap)` | `Router::route(&self, req: &RouteRequest)` and closures over `&RouteRequest`, reading `req.service()`, `req.path()`, `req.authority()` and `req.metadata()` |
| `core_group(&group, CoreId)`, the public `CoreGroup` and its inboxes | `Slots::new(name, n).add_server(..)`, which joins the slots itself; `Mailbox` for messages between them |
| `CoreAwareChannel::new(endpoint, key_fn)`, `.connections_per_core(n)`, `core_of(key)`, `ready()` fetching the placement | `SlotAwareChannel::new(endpoint).route_by(router)`, `Endpoint::max_connections_per_address` per slot |

## See also

- [wire.md](wire.md): the hint and `CONNECT slot-K` on the wire.
- [generic-clients.md](generic-clients.md): steering stock Go, Java and Node gRPC clients with `CONNECT slot-K`.
- [architecture](../architecture/SKILL.md): slots, the life of a call, flow control.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): both run on the owner slot.
- API: [`grpc_compio::routing`](https://docs.rs/grpc-compio/latest/grpc_compio/routing/), [`SlotAwareChannel`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.SlotAwareChannel.html).
