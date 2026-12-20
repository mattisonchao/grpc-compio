---
name: core-routing
description: Run each call on the core that owns its route key, with placements (HashPlacement, BucketPlacement, your own), CoreGroup inboxes, and CoreAwareChannel calling the owner core directly. Use when per-core state is sharded and calls must reach the shard's core.
---

# Core routing

A thread-per-core service keeps each piece of state (a shard, a tenant) on one core. Core routing makes every call run on that core, whichever core accepted its connection.

- A **route key** is a `u64` taken from the call's headers (for example a `shard-id` metadata entry). The message body isn't read yet, so the key can't come from it.
- A **placement** maps the key to its owner: `Placement::core_of(key) -> Option<CoreId>`. `None` runs the call where it arrived.
- A **`CoreGroup`** gives each core an inbox, so one core can hand work to another.

Everything is in `grpc_compio::routing`.

## Placements

| Placement | Owner of `key` | Use it when |
|---|---|---|
| `HashPlacement::new(n)` | `jump_hash(mix64(key), n)` | Many keys per core. Fixed, documented function: clients in any language can compute it (test vectors in `crates/grpc-compio/tests/data/placement_vectors.txt`). Changing `n` moves only about `1/n` of the keys. |
| `BucketPlacement::new(n, buckets)` | `table[mix64(key) % buckets]`, table starts as `bucket % n` | Few keys, or you need to move load. `reassign([(bucket, core)])` moves buckets at runtime and bumps the version; clones share the table. `table()` is a snapshot, `replace(table)` takes a newer one. |
| your type `impl Placement` | whatever your table says | The owner is decided by the application (say, the core with the fewest shards). Clients can't compute it. |

Every core, and the code that places your state, must see the same answer for a key at a given moment.

## A routed service

Each core builds its own server, joins the group as its core and routes by the `shard-id` header:

```rust
use std::cell::RefCell;
use std::collections::HashMap;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{CoreGroup, CoreId, HashPlacement};
use grpc_compio::server::{serve_per_core, Server};
use grpc_compio::{Request, Response, Status};

pub mod kv {
    grpc_compio::include_proto!("kv");
}
use kv::store_server::{Store, StoreServer};
use kv::{GetReply, GetRequest};

/// The shards this core owns: plain `RefCell`, only this core touches them.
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

fn shard_id(_path: &str, metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cores = 4;
    let group = CoreGroup::new(cores);
    let server = serve_per_core(cores as usize, "[::]:50051".parse()?, move |core: CoreId| {
        Server::builder()
            .core_group(&group, core)
            .route_by(HashPlacement::new(cores), shard_id)
            .add_service(StoreServer::new(Shards::default()))
    })?;
    server.join()?;
    Ok(())
}
```

The client puts the key in the request metadata:

```rust
let mut request = Request::new(GetRequest { shard: 7 });
request.metadata_mut().insert("shard-id", "7".parse()?);
let reply = client.get(request).await?;
```

- `route_by` without `core` is a setup mistake: every `serve*` method returns `transport::Error::Config` before it binds anything.
- While it serves, the server drains its core's inbox itself. If you took it with `CoreGroup::take_inbox` first, drain it yourself on that thread (`rt::spawn(inbox.run())`). You can also send your own work to a core with `group.handle(id).send(job)` or `.spawn(|| async { .. })`.

## A call on the wrong core

The accepting core reads the headers, computes the key and its owner, and hands the call, unread, to the owner's inbox. The owner runs it through its own observer, interceptors and handler, with the same deadline and flow control as a call it accepted. The connection stays where it was: every frame of the call still passes through the accepting core.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Core 1 accepts
    participant O as Core 2 owner
    C->>A: HEADERS with shard-id 7
    A->>A: route_by key = 7, owner = core 2
    A->>O: call head and stream, via core 2 inbox
    O->>O: observer, interceptor, handler
    C->>A: DATA request message
    A-->>O: request frames passed on
    O-->>A: response headers, messages, trailers
    A-->>C: on the same HTTP/2 stream and connection
```

## When ownership moves: the bounce

Ownership is checked when a call arrives on a core, not while it runs: a running call stays where it started. With `HashPlacement` the owner never changes while the server runs. With `BucketPlacement` or a custom placement, a core can see a stale owner.

```mermaid
sequenceDiagram
    participant A as Core 0 accepts
    participant S as Core 1 stale owner
    participant N as Core 2 new owner
    A->>A: core_of(key) says core 1
    A->>S: hand-off 1
    S->>S: core_of(key) says core 2, not me
    S->>A: hand the call back, unread
    A->>A: look the owner up again: core 2
    A->>N: hand-off 2
    N->>N: owns the key, runs the call
    Note over A,N: after 4 hand-offs the call fails with Unavailable
```

Exactly what happens:

- A core that no longer owns the key gives the call back to the accepting core, never sideways. If the accepting core now owns the key, the call runs there.
- At most 4 hand-offs per call. Then the accepting core answers `Unavailable` ("the owner of the call's route key kept moving") as a Trailers-Only response. The handler never ran.
- The owner's server has stopped (its inbox is closed) or no server serves that core: `Unavailable`. An owner whose server hasn't started yet: the call waits in its inbox.
- A placement naming a core outside the group: `Internal`.
- The client sees `Unavailable`, which it may retry. A handed-off call that succeeds carries the placement stamp (`grpc-compio-placement`), so a [`CoreAwareChannel`](#calling-the-owner-core-directly-coreawarechannel) learns that ownership moved.

## Calling the owner core directly: `CoreAwareChannel`

A hand-off costs a trip through the accepting core. A client that knows the placement can skip it: each core also listens on a **core port** of its own, and `CoreAwareChannel` sends each call to the port of the core that owns its key (single-server core routing, also called autosharding). Which server a key lives on stays the application's choice: a `CoreAwareChannel` talks to one server.

```mermaid
flowchart LR
    c["CoreAwareChannel"] -- "1: Placement/Get on the shared port" --> s["shared port"]
    s -- "hash or bucket table, version" --> c
    c -- "2: key 7 -> core 2" --> p2["core 2 port"]
    p2 --> h["handler on core 2, no hand-off"]
    c -. "no key, unknown placement, port down" .-> s
```

On the server, give each core's listener a core port. A server with `core_group` and `route_by` then serves the placement (`grpc_compio.v1.Placement`) itself:

```rust
let listener = Listener::bind(addr, ListenerOptions::new().core_port(0)).await?; // 0: any free port
Server::builder()
    .core_group(&group, me)
    .route_by(HashPlacement::new(cores), shard_id)
    .add_service(StoreServer::new(Shards::default()))
    .serve_with_listener(listener, shutdown)
    .await?;
```

On the client, give the channel the same key function as the server's `route_by`:

```rust
use grpc_compio::client::{CoreAwareChannel, Endpoint};

let channel = CoreAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"), shard_id)
    .connections_per_core(2); // optional: default 1
channel.ready().await?; // optional: until the placement is known, calls go to the shared port
let client = StoreClient::new(channel.clone());
```

- The channel fetches the placement on the first call (or `ready()`), then connects to each core port lazily, on the same host, with the endpoint's settings. TCP endpoints only.
- **Shared port fallback.** Calls go to the shared port, and are handed off there as usual, in these cases:
  - their key is `None`;
  - the placement isn't known yet, or its last fetch failed;
  - the owner core has no core port;
  - the placement is your own type (only `HashPlacement` and `BucketPlacement` describe themselves to clients).
- **Core port down.** A call that fails `Unavailable` on a core port that isn't connected is sent again on the shared port (a call to a core port never waits for it to connect, even with `wait_for_ready`), that core is skipped, with backoff, and the placement is fetched again, since a restarted server may have moved its core ports.
- **Placement changes.** A handed-off response carries `grpc-compio-placement: <cores>.<version>`. The client fetches the placement again, at most once a second, when the stamp shows a different core count or a newer version (a `BucketPlacement` bucket moved), and whenever a call it sent straight to a core port was handed off: its view is wrong even if the stamp looks the same (a restart moved the core ports, or a bucket table came back at an older version).
- **Restarts.** Each core port is its own listener on its core, so a reconnect always lands on the same core. What a restart can change (the core count, the ports, the bucket table) is learned by the refetches above.
- **Several connections per core.** `.connections_per_core(n)` (default 1, at most 10) keeps up to `n` connections to each core port, so one core's calls aren't held to one HTTP/2 connection's stream limit, flow control and TCP stream. A call takes the connection with the fewest open streams (ties in turn); another opens only when every one is busy (3/4 of the server's `max_concurrent_streams`, or 75 streams when it sets none), and an extra one closes after 30 s with no stream. All of them land on the core.
- **Errors.** A failed fetch shows only in `ready()`; calls keep working through the shared port. `core_of(key)` tells where a key goes right now. `state()` and `wait_for_state_change()` follow the shared port's connection.
- `CoreAwareChannel` is `!Send`: make one per client core, as with `Channel`.

## See also

- [architecture](../architecture/SKILL.md): cores, the life of a call, flow control.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): both run on the owner core.
- API: [`grpc_compio::routing`](https://docs.rs/grpc-compio/latest/grpc_compio/routing/).
