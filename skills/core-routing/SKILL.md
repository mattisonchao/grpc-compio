---
name: core-routing
description: Run each call on the core that owns its route key, with placements (HashPlacement, BucketPlacement, your own) and CoreGroup inboxes. Use when per-core state is sharded and calls must reach the shard's core.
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
use grpc_compio::transport::{serve_per_core, CoreIndex, Server};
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

fn shard_id(_method: &str, metadata: &MetadataMap) -> Option<u64> {
    metadata.get("shard-id")?.to_str().ok()?.parse().ok()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cores = 4;
    let group = CoreGroup::new(cores);
    let server = serve_per_core(cores as usize, "[::]:50051".parse()?, move |CoreIndex(core)| {
        Server::builder()
            .core_group(&group, CoreId::new(core as u32))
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

- `route_by` without `core_group` panics when the server starts serving.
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
- Nothing tells the client where the owner is: there is no redirect status or trailer. The client just sees `Unavailable`, which it may retry.

## Client placement prediction (PLANNED)

Planned, not implemented: the client computes the owner core itself and sends the call on a connection that core accepted, so no hand-off is needed.

```mermaid
flowchart LR
    k["request with shard-id 7"] --> p["client: HashPlacement::new(n).core(7)"]
    p --> c2["connection held by core 2"]
    c2 --> h["handler on core 2, no hand-off"]
```

Today any connection is correct, because the server hands calls off. `HashPlacement` and `BucketTable` are public, so your application can already compute the owner, but the client does not pick a connection by it.

## See also

- [architecture](../architecture/SKILL.md): cores, the life of a call, flow control.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): both run on the owner core.
- API: [`grpc_compio::routing`](https://docs.rs/grpc-compio/latest/grpc_compio/routing/).
