---
name: server
description: Configure and run a grpc-compio server: builder options, services, serving on every slot, mailboxes between slots, graceful shutdown, keep-alive, connection idle/age limits, resource limits and overload protection (connection limits, per-connection concurrency limits, load shedding). Use when building or tuning a server.
---

# Server

A server is a `Server::builder()`, one or more services, and a serve call. Everything runs on the slot that serves it.

```rust
use std::time::Duration;
use grpc_compio::server::Server;

Server::builder()
    .listen("[::1]:50051".parse()?)
    .timeout(Duration::from_secs(30))
    .http2_keepalive_interval(Duration::from_secs(60))
    .max_connection_age(Duration::from_secs(30 * 60))
    .add_service(GreeterServer::new(MyGreeter::default()))
    .add_service(health_service)
    .serve()
    .await?;
```

`add_service` turns the builder into a `Router`; the router's `add_service` adds more. A later service with the same name replaces an earlier one. Calls to an unknown service end with `Unimplemented`.

## Services by name, and a catch-all

A service's name usually comes from its type (`NamedService::NAME`). Two router (and builder) methods cover the rest, for any type that implements `Service`:

```rust
let router = Server::builder()
    .add_service(health_service)
    // A name known only at runtime, or one type serving several names.
    .add_service_named("kv.KvClient", Forwarder::new(client_backend))
    // Every call no service takes: any other service, any path.
    .fallback(Proxy::new(upstream));
```

- `add_service_named(name, service)` adds `service` under `name` (`package.Service`), as `add_service` does with `S::NAME`. A generated server answers its methods under that name too (an old name kept for clients that still use it, say): it matches a call by the method alone, once the router has chosen it by the service. As a fallback it answers any service's method of the same name.
- `add_service_for_host(host, service)` serves `service` only to calls whose `:authority` is exactly `host` (port included if the client sent one), as gRPC C++'s `RegisterService(host, service)`. A call goes to its host's service, else the host-less one from `add_service`, else the fallback, else `Unimplemented`.
- `fallback(service)` serves every call no added service takes, whatever its service name, so a proxy or a gateway can take whole services it doesn't know at build time. The handler reads what was called from `call.path()` (`/package.Service/Method`) and answers `Unimplemented` itself for what it can't serve. Without a fallback, unknown services end with `Unimplemented`, as before.
- Authorization policies run first, for the fallback too: a denied call never reaches it.

## Routes built apart

`Routes` is a set of services (and an optional fallback) without server settings, as tonic's. Build it in one place and add it with `Server::add_routes` or `Router::add_routes`:

```rust
let mut builder = Routes::builder();
builder.add_service(greeter);
if with_admin {
    builder.add_service(admin);
}
let router = Server::builder().add_routes(builder.routes());
```

- `Routes::new(svc)` / `Routes::default()`, then `add_service`, `add_optional_service`, `add_service_named` and `fallback`, all by value; `RoutesBuilder` (`Routes::builder()`) adds through `&mut self` and ends with `routes()`.
- A later service with the same name replaces an earlier one, inside `Routes` and when routes join a router. The routes' fallback, if they have one, replaces the router's.
- There is no axum or tower glue (tonic's `into_axum_router`): serve plain HTTP on another port, or take unknown paths with `fallback`.

## Handlers that keep their service

`grpc_compio_build::configure().use_rc_self(true)` (tonic's `use_arc_self`) generates service traits whose methods take `self: Rc<Self>`, so a handler can move its service into a task it spawns. Handlers run on one slot and need no `Send`, so it's an `Rc`, not an `Arc`. Share an existing `Rc` with `FooServer::from_rc(rc)`.

## Builder options

| Method | Default | What it does |
|---|---|---|
| `initial_stream_window_size` | 1 MiB | HTTP/2 window of each stream |
| `initial_connection_window_size` | 16 MiB | HTTP/2 window of each connection |
| `max_concurrent_streams` | not set (no limit) | Most calls a client may have open on one connection |
| `max_frame_size` | 16 KiB | Largest HTTP/2 frame accepted (`SETTINGS_MAX_FRAME_SIZE`) |
| `http2_max_pending_accept_reset_streams` | h2's, 20 | Most streams a client may open and reset before the server takes them up; past it, `GOAWAY` `ENHANCE_YOUR_CALM` (the HTTP/2 rapid-reset attack, CVE-2023-44487) |
| `http2_max_local_error_reset_streams` | h2's, 1024 | Most streams the server may reset for client protocol errors; past it, `GOAWAY` `ENHANCE_YOUR_CALM` |
| `http2_max_header_list_size` | 16 KiB | Most request metadata a call may carry, announced in `SETTINGS_MAX_HEADER_LIST_SIZE`; more fails `RESOURCE_EXHAUSTED` before the handler (gRPC C++'s hard limit) |
| `http2_soft_max_header_list_size` | 8 KiB | Above this, some calls fail `RESOURCE_EXHAUSTED` at random, more the closer to the hard limit (gRPC C++'s soft limit) |
| `http2_header_table_size` | 4096 | HPACK table clients may use for what they send (`SETTINGS_HEADER_TABLE_SIZE`) |
| `http2_encoder_header_table_size` | the client's offer | Cap on the HPACK table the server compresses its headers with; 0 turns indexing off |
| `timeout` | none | Cap on every call's deadline, whether or not the client sent one |
| `handshake_timeout` | 120 s | Time a new connection has to start HTTP/2 |
| `http2_keepalive_interval` | 2 h (as gRPC C++ and grpc-go) | Ping a client after this long without reading from it; `None` turns it off |
| `http2_keepalive_timeout` | 20 s | Close if the ping isn't answered in time |
| `http2_keepalive_min_interval` | 5 min | Least time a client must leave between pings, as grpc-go and gRPC C++; three too soon get GOAWAY ENHANCE_YOUR_CALM ("too_many_pings"), gRFC A8. `None` turns enforcement off |
| `http2_keepalive_permit_while_idle` | false | Let clients ping every `http2_keepalive_min_interval` with no call open (otherwise once every two hours) |
| `max_connection_idle` | off | GOAWAY after this long with no open calls |
| `max_connection_age` | off | GOAWAY once the connection is this old, ±10% jitter |
| `max_connection_age_grace` | unlimited | After the age GOAWAY, how long calls get before the connection closes |
| `authenticate` | none | Async check of who calls, before routing ([interceptors-and-observers](../interceptors-and-observers/SKILL.md#who-sends-a-call-authenticate)) |
| `interceptor` | none | Your code around every call, on the slot that runs it: an async closure over `&mut Call`, or an `Interceptor`; the first added is the outermost ([interceptors-and-observers](../interceptors-and-observers/SKILL.md#interceptors)). For one service, the generated `with_interceptor` |
| `max_connections` | no limit | Most connections each slot serves; past it, new ones are closed at accept ([overload](#overload-protection)) |
| `concurrency_limit_per_connection` | no limit | Most calls each connection runs; the rest wait, deadlines running |
| `queue_limit_per_connection` | the limit | Most calls waiting on one connection; past it, calls are shed |
| `load_shed` | off | `LoadShed`: shed calls past a slot's running or waiting calls, or its memory budget for request bytes, with `RESOURCE_EXHAUSTED` |
| `tcp_nodelay` | on | `TCP_NODELAY` on each connection, when the server binds its own listener (`Server::listen`); otherwise `ListenerOptions::tcp_nodelay` |
| `tcp_tx_zerocopy` | off (`None`) | Writes of at least this many bytes go zero-copy (io_uring `SEND_ZC`; C++ suggests 16 KiB), when the server binds its own listener. See [performance](../performance/SKILL.md#zero-copy-sends) |
| `tcp_keepalive`, `tcp_keepalive_interval`, `tcp_keepalive_retries` | off | TCP keep-alive (idle time, probe interval, probe count; tonic's setters) on each connection, likewise; `ListenerOptions` takes the same three setters |
| `tcp_user_timeout` | the `http2_keepalive_timeout` (20 s) while keep-alive PINGs are on | `TCP_USER_TIMEOUT` (gRFC A18, Linux only): how long sent data may go unacknowledged before the kernel drops the connection; `None` leaves it unset. `ListenerOptions::tcp_user_timeout` sets it per listener and wins |
| `observer` | none | A `CallObserver` that sees every call start and end |
| `tls_config` | plain h2c | Serve TLS (`tls` feature); clients must pick HTTP/2 with ALPN |
| `route_by` / `route` | calls stay where they arrive | Run each call on the slot that owns its key, with your own `Router` and `Placement` ([slot-routing](../slot-routing/SKILL.md)) |

Metadata limits follow gRPC C++: a call's metadata is measured as HTTP/2 measures a header list (each name and value plus 32 bytes). Over the hard limit a call always fails `RESOURCE_EXHAUSTED`, between the soft and the hard limit a random share does, so clients near the limit find out early. The server announces the hard limit, and response headers or trailers bigger than what a client announced fail the call `RESOURCE_EXHAUSTED` instead of going out. Over HTTP/3, h3 answers a request over the hard limit with HTTP 431 itself.

Message size limits are set on each generated service, as in tonic:

```rust
let svc = GreeterServer::new(MyGreeter::default())
    .max_decoding_message_size(16 << 20) // requests; default 4 MiB
    .max_encoding_message_size(16 << 20); // responses; default no limit
```

## Serving on every slot

`Router::serve` serves on the caller's own compio runtime, on one thread. `Slots` starts one thread and one compio runtime per slot, and runs your servers on all of them. Its closure runs once on each slot and returns that slot's server; every slot binds the server's address with its own `SO_REUSEPORT` socket. Services never cross threads and can hold `Rc`/`RefCell` state.

```rust
use grpc_compio::server::{Server, Slots};

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::]:50051".parse()?;
    let slots = Slots::new("api", 4)
        .add_server(move |_slot| {
            Server::builder()
                .listen(addr)
                .add_service(GreeterServer::new(MyGreeter::default()))
        })
        .serve(); // returns at once
    slots.ready().await?; // every slot serves, or why not
    println!("listening on {:?}", slots.local_addrs());
    slots.await?; // until they stop; the first error wins
    Ok(())
}
```

- **The name** (`api`) names the threads (`api-0`, `api-1`, ...), and the slots in log lines and errors. Linux shows 15 bytes of a thread's name: a long name is cut short, never the number.
- **Nothing accepts until every slot is ready.** The last slot to get there binds every address for all of them, so port 0 picks one port per server, shared by the slots (`local_addrs()` lists them in `add_server` order). Every slot must listen on the same address; if not, or if a port is in use, the handle returns the error.
- **A slow slot is waited for.** The log names it every 10 seconds, with no limit: opening a large shard may take minutes.
- **A slot that fails stops them all.** A closure or a server that returns an error, or a panic, stops every slot, and the handle returns that error. Calls in flight get their server's `shutdown_grace`, or 10 s without one, and each mailbox 5 s; a slot whose thread is blocked is left behind after 5 s.
- **A task the slot stands or falls with:** `slot.spawn(task)` runs a future that returns `Result<(), E>` beside the slot's servers (a flusher, a lease keeper). A panic or an `Err` stops every slot and the handle returns it, as `HandlerPanics::Propagate` does for a handler; `Ok` just ends the task. A task still running when the slots stop is cancelled once the servers have stopped. A task spawned another way can fail without the slots noticing.
- **The closure** may return the server, a `Result`, or a future of one: `|slot| async move { Ok(Server::builder().listener(Listener::bind_unix(path).await?).add_service(..)) }`. With `Server::listener`, each slot serves a listener of its own (a Unix socket, an incoming stream, an external acceptor).
- **Several servers:** call `add_server` once per port, say one for clients and one for the servers' own traffic ([slot-routing](../slot-routing/SKILL.md#several-ports-on-one-slot)).
- `Server::http3(true)` (with a `tls_config`) also serves HTTP/3 on UDP on the server's port, on every slot.
- The kernel spreads connections across the sockets (Linux); a connection stays on the slot that accepted it, and so do its calls.
- To share state between slots, create it once outside the closure (`Arc<RwLock<..>>`, a `Mutex` or a concurrent map) and clone it into each slot's service. To split state by a header key instead, use `route_by(placement, router)`: see [slot-routing](../slot-routing/SKILL.md).
- `slots.stats()` gives each slot's open connections and calls, and the calls `route_by` handed between slots; grpc-compio-otel exports them as per-slot metrics ([observability](../observability/SKILL.md#per-slot-metrics)).
- One slot of its own is a `Slot::new("control")`, with the same methods and closures that run once.
- Under compio-sim, slots are the cores of the calling simulated process ([testing](../testing/SKILL.md)).

Other listeners: `Listener::bind_unix(path)` for Unix sockets, `Listener::in_process()` for a server and clients on the same slot without sockets, and `Listener::from_incoming(stream)` or `Listener::external()` for connections you accept yourself ([transports](../transports/SKILL.md#custom-transports)).

### State and messages: a mailbox

A slot's servers can share state that lives on the slot, and other slots can message it. Implement `Mailbox` on that state and give it to the slots:

```rust
use grpc_compio::server::{Mailbox, Server, SlotContext, Slots};

/// The shards this slot owns.
struct Shards(RefCell<HashMap<u64, Shard>>);

enum Command {
    Open(u64),
    /// Asks which shards are open; the answer comes back in a oneshot.
    List(oneshot::Sender<Vec<u64>>),
}

impl Mailbox for Shards {
    type Message = Command;

    async fn on_message(&self, _slot: &SlotContext<Self>, command: Command) {
        match command {
            Command::Open(shard) => { self.0.borrow_mut().insert(shard, Shard::new(shard)); }
            Command::List(answer) => { let _ = answer.send(self.0.borrow().keys().copied().collect()); }
        }
    }
}

let slots = Slots::new("api", 4)
    .mailbox(|slot| async move { Ok(Shards::open(slot.id()).await?) })
    .add_server(move |slot| Server::builder().listen(addr).add_service(StoreServer::new(Store { slot })))
    .serve();

// In a handler, on the slot: a direct call, no message.
let open = self.slot.local().0.borrow().contains_key(&7);
// To another slot; Ok says it is in the mailbox, not that it was handled.
self.slot.mailbox(2).mail(Command::Open(7)).await?;
// Outside the slots.
slots.mailbox(2).mail(Command::Open(7)).await?;
```

- gRPC calls don't go through the mailbox: handlers use `slot.local()`. Call `mailbox` before `add_server`, so the closures get a slot that has it.
- **One at a time, in one order.** A slot handles one message at a time, in the order they went in, whoever sent them. Spawn a task for work the others shouldn't wait for.
- **Bounded:** a mailbox holds 1,024 messages. `mail` waits for room, `try_mail` doesn't. Both give the message back when the slot has stopped; `error.kind()` says why. Two slots that `mail` each other from `on_message`, both full, wait for ever: use `try_mail` there, or a task.
- **There is no reply.** Put a oneshot sender in the message, as `List` does, and await it in a handler or a task, never in `on_message`. A slot that stops drops the messages it didn't handle, so the wait ends with an error.
- A mailbox starts before its slot's servers and stops after the servers of every slot; `Mailbox::stop` runs last. `Mailbox::on_shutdown` runs first when a graceful shutdown starts ([shutdown](#shutdown)).

### Two sets of slots

Keep cluster-wide work (membership, assignment, failure detection, admin) out of the slots that own your shards: run it on a `Slot` of its own in the same process, with its own port, TLS, limits and CPU. A `SlotBridge` joins the two mailboxes, whichever side starts first:

```rust
use grpc_compio::server::{Bridged, Cpus, Slot, SlotBridge, Slots};

impl Bridged for Control { type Peer = Shards; }
impl Bridged for Shards { type Peer = Control; }

let control_link = SlotBridge::<Control, Shards>::new();
let control = Slot::new("control")
    .cpu(6)
    .mailbox(|_slot| Control::default())
    .bridge(&control_link)
    .add_server(move |slot| control_server(slot, control_addr))
    .serve();
let data = Slots::new("data", 6)
    .cpus(Cpus::List(vec![0, 1, 2, 3, 4, 5]))
    .mailbox(|slot| Shards::new(slot.id()))
    .bridge(&control_link)
    .add_server(move |slot| data_server(slot, data_addr))
    .serve();

// On control: shard 7 goes to data slot 2.
slot.bridge().mailbox(2).mail(Command::Open(7)).await?;
// On a data slot: control has one slot, number 0.
slot.bridge().mailbox(0).mail(Event::Opened(7)).await?;
```

- A closure may wait for the other set. Mailboxes run while the `add_server` closures do, so the data closures can await what only the control slot can mail them, and its closure their oneshot answers; no port opens before. If one set fails, drop the other's handle: it ends, though its closures still wait.
- Mail to a side that hasn't started waits for it; to one that has stopped, it fails, until another set takes its place: give the same bridge to a new set, and mail across goes to that one. The bridge keeps neither side running.
- Give the two sets **disjoint CPU lists**. `Pack` and `Spread` can't leave the control slot's CPU out, and grpc-compio doesn't check that two sets' CPUs don't overlap.
- A control slot among the data slots (the last one, say, reached by a key of its own) is not recommended: its work competes with the data slots' routing, and it shares their port, TLS and limits.
- To send gRPC calls, not messages, from one set's port to the other's server, use a `ServerBridge` ([slot-routing](../slot-routing/SKILL.md#a-bridge-to-another-server)).

### Pinning slots to CPUs

By default the kernel schedules each slot's thread on any CPU, and moves it when it likes. `cpus` pins every slot to a CPU of its own (checked on Linux, best effort elsewhere):

```rust
use grpc_compio::server::{Cpus, Server, Slots};

let slots = Slots::new("api", 6)
    .cpus(Cpus::Spread)
    .add_server(move |slot| {
        // slot.cpu() is Some(cpu) here
        Server::builder()
            .listen(addr)
            .add_service(GreeterServer::new(MyGreeter::default()))
    })
    .serve();
for slot in slots.stats().slots() {
    println!("slot {} on CPU {:?}", slot.slot, slot.cpu);
}
```

| `Cpus` | Slots go to |
|---|---|
| `Any` (default) | any CPU; the kernel decides |
| `Spread` | distinct physical cores, taking the NUMA nodes in turn: the most memory bandwidth |
| `Pack` | distinct physical cores, filling as few NUMA nodes as possible: the cheapest `route_by` hops |
| `List(vec![..])` | slot `i` on `list[i]` |

- CPUs come from the process's allowed set (`sched_getaffinity`), so a container's cpuset is respected. `Spread` and `Pack` read the topology from `/sys/devices/system/cpu` and use hyperthread siblings only once every physical core is taken, with a warning.
- More slots than allowed CPUs, a listed CPU outside the allowed set, a duplicate, or a list whose length isn't the slot count fail with `Error::Config` before anything binds. Under compio-sim it does nothing, and no slot has a CPU.
- Each slot's runtime is built with compio's `RuntimeBuilder::thread_affinity`, which pins the thread before the io_uring driver exists, so the driver's kernel workers share the slot's CPU on purpose. compio only logs a failed pin, so on Linux grpc-compio reads the affinity back: a thread that may run anywhere but its CPU fails its slot, and so all of them, with `Error::Io`; it never runs unpinned.
- Off Linux the plan takes CPUs `0..n` with no topology and nothing fails: compio pins as well as the platform allows (on macOS, an affinity hint).
- `Slots` logs one `info` line with the slots it pinned, and a `warn` when the cgroup CPU quota (`cpu.max`) is smaller than the allowed CPUs.

When to pin: dedicated CPUs or a cpuset, machines with several NUMA nodes, and HTTP/3 or reuseport steering, which assume slot `i` serves on its own CPU. When not to: a container with only a CPU quota, or a shared or overloaded machine, where a pinned slot waits for its one CPU instead of moving to an idle one. Pinning doesn't reserve a CPU: other processes still run there unless the CPUs are isolated (`isolcpus`, a cpuset). Leave a few CPUs to network interrupts with `Cpus::List`, and give the slots that `route_by` sends control work to CPUs of their own the same way.

To measure the gain on your machine, run the benchmark server with `GRPC_COMPIO_BENCH_CPU_PLACEMENT=spread` (or `pack`, or a CPU list) and compare it with `unpinned` (`Any`).

## Shutdown

```rust
// Any future works as the signal; ctrl_c needs compio's `signal` feature.
Server::builder()
    .listen(addr)
    .add_service(svc)
    .serve_with_shutdown(async {
        let _ = compio::signal::ctrl_c().await;
    })
    .await?;
```

When the signal completes (or on slots, `SlotsHandle::shutdown` is called, or the handle is dropped):

1. the listener closes, so new clients are refused,
2. every serving connection sends GOAWAY: no new calls, calls in flight go on,
3. a connection still in its handshake is closed,
4. the serve call returns once every connection has ended.

On slots, `Mailbox::on_shutdown` runs first, on every slot. End your long streams there: they don't end by themselves, and would hold their server up until its grace (the health service's `Watch` streams do end, with `CANCELLED`, as their server's shutdown starts). The servers wait for it (for at most the shutdown's grace, or the first server's), and mail is still handled meanwhile. A panic in it is a slot's failure; after a failure it doesn't run.

Then the servers stop in `add_server` order: each one on every slot before the next begins, then the mailboxes. So add the server the others depend on last. After a failure, all stop at once.

By default shutdown has no deadline of its own: calls in flight get as long as they need. `Server::shutdown_grace(Duration)` bounds it, as gRPC C++'s `Server::Shutdown(deadline)`: once the grace has passed, the calls still running are cancelled (their handlers are dropped, observers see `Cancelled`, the streams are reset with HTTP/2 `RST_STREAM` CANCEL or `H3_REQUEST_CANCELLED`, so clients get `Cancelled`), then the connections close. A connection whose client stopped reading is closed outright 1 s later. `SlotsHandle::shutdown_with_grace(grace)` overrides every server's grace for one shutdown (each gets it in its turn); only the first shutdown counts.

```rust
let slots = Slots::new("api", 4)
    .add_server(move |_slot| Server::builder().listen(addr).add_service(svc()))
    .serve();
slots.shutdown_with_grace(Duration::from_secs(10)); // cancel what still runs after 10 s
slots.await?;
```

## Connection lifecycle

```mermaid
stateDiagram-v2
    [*] --> Handshaking: connection accepted
    Handshaking --> Serving: HTTP/2 handshake done
    Handshaking --> Closed: handshake_timeout, or shutdown
    Serving --> Draining: shutdown signal, sends GOAWAY
    Serving --> Draining: idle for max_connection_idle, sends GOAWAY
    Serving --> Draining: max_connection_age reached, sends GOAWAY
    Serving --> Closed: keep-alive ping unanswered
    Draining --> Closed: last call ended
    Draining --> Closed: max_connection_age_grace expired
    Draining --> Closed: shutdown_grace expired, calls cancelled
    Draining --> Closed: keep-alive ping unanswered
    Closed --> [*]
```

A connection starts **Handshaking**, **Serves** calls, then **Drains** after a GOAWAY (only in-flight calls run). It becomes **Closed** when HTTP/2 finishes draining. From any state, the client closing the connection or an I/O error also closes it. The age grace runs even when the drain started for another reason.

## Keep-alive, idle and age timers

```mermaid
flowchart LR
    q["nothing read for keepalive_interval"] --> p["send PING"]
    p --> w{"answer or any read within keepalive_timeout"}
    w -->|yes| q
    w -->|no| x["close connection"]
    i["no open calls for max_connection_idle"] --> g["GOAWAY and drain"]
    a["age reaches max_connection_age"] --> g
    g --> gr["grace expires: close"]
```

- **Keep-alive** pings only a quiet client: any bytes read push the next ping back, and while a ping is out, a busy client's reads also count. It keeps running while draining.
- **Ping enforcement** (`http2_keepalive_min_interval`, 5 minutes by default, as grpc-go and gRPC C++ servers) sends GOAWAY ENHANCE_YOUR_CALM ("too_many_pings") to a client that pings too often, and the connection closes; gRPC clients, this one included, then ping half as often. New in 0.7: 0.6 and earlier didn't enforce, so a client pinging more often than every 5 minutes, or while idle without `http2_keepalive_permit_while_idle`, is now disconnected. `.http2_keepalive_min_interval(None)` keeps the old behavior.
- **Idle** counts from the last call ending (or from the handshake). It closes connections clients forgot.
- **Age** makes clients reconnect so load balancers can spread them again; the ±10% jitter keeps connections made together from going together. Grace (if set) then bounds the drain.
- **TCP keep-alive** (`tcp_keepalive`, off by default as in tonic and gRPC C++) is the kernel's own probe: it finds a client that vanished, a killed node or a partition, on a connection that is idle, without HTTP/2 PINGs. `.tcp_keepalive(Duration::from_secs(15)).tcp_keepalive_interval(Duration::from_secs(15)).tcp_keepalive_retries(9)` matches grpc-go's server. compio-sim models it.

## Overload protection

Three limits keep a busy server serving what it has instead of taking on more. All are off by default, and all are per slot: a slot counts only its own connections and calls, so no count crosses slots.

```rust
use std::time::Duration;
use grpc_compio::server::{LoadShed, Server};

Server::builder()
    .max_connections(10_000)               // per slot; more are closed at accept
    .concurrency_limit_per_connection(64)  // more calls wait on the connection
    .queue_limit_per_connection(64)   // more than that are shed
    .load_shed(
        LoadShed::new()
            .concurrency_limit(2_000)          // running on the slot
            .queue_limit(1_000)   // waiting on the slot's connections
            .max_buffered_bytes(64 << 20) // request bytes held for handlers
            .retry_pushback(Duration::from_millis(100)),
    );
```

```mermaid
flowchart LR
    c["new connection"] --> m{"slot below max_connections?"}
    m -->|no| x["closed at accept"]
    m -->|yes| s["served"]
    r["new call"] --> l{"connection below its limit?"}
    l -->|yes| run{"slot below concurrency_limit?"}
    l -->|no| q{"room in the connection's queue and the slot's?"}
    q -->|yes| w["waits; starts when a call ends, or its deadline ends it"]
    q -->|no| shed["RESOURCE_EXHAUSTED"]
    w --> run
    run -->|yes| b{"slot below max_buffered_bytes?"}
    b -->|yes| h["handler runs"]
    b -->|no| shed
    run -->|no| shed
```

- **`max_connections`** is gRPC C++'s `GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS`, per slot. Past it a new connection is closed as soon as it is accepted, before TLS or HTTP/2, so its client fails fast (`UNAVAILABLE`) and can try another server. Every connection counts until it closes, draining ones too. On `n` slots, up to `n` times as many are served. HTTP/2 listeners only.
- **`concurrency_limit_per_connection`** is tonic's: calls past the limit wait on their connection, first in, first out, and start as calls end. A waiting call's deadline runs; one that passes ends `DEADLINE_EXCEEDED` without its handler running. Unlike `max_concurrent_streams`, which the client enforces, this is the server's own limit: waiting calls are streams the client has open. Calls routed to another slot count on the connection they arrived on. HTTP/2 only.
- **Shed calls** end `RESOURCE_EXHAUSTED` at once (Trailers-Only), before authorization or the handler run; observers see them start and end. That is what gRPC C++ answers when its resource quota runs out, and what gRPC's status codes give a server out of resources (tonic's `load_shed` answers `UNAVAILABLE`; gRPC C++ wins where they differ). `queue_limit_per_connection(0)` sheds at the limit instead of waiting, as tonic's `load_shed` in front of its concurrency limit does.
- **Retries.** A shed call was seen by the server, so clients never retry it transparently. A retry or hedging policy that lists `RESOURCE_EXHAUSTED` does; `retry_pushback` adds gRFC A6's `grpc-retry-pushback-ms`, and grpc-compio clients (and other gRPC clients) then wait that long instead of their backoff, or for hedging, send the next attempt then.
- **Graceful shutdown and keep-alive** go on as usual: waiting calls are accepted streams, so after GOAWAY they still run, in turn; keep-alive pings a connection whose calls wait like any other.
- **Memory budget.** `max_buffered_bytes` counts the request bytes the server has read from the transport and holds for handlers (the message a handler waits for, and those it hasn't asked for yet), per slot; bytes still in the HTTP/2 or HTTP/3 flow-control window don't count. A message stops counting once its handler takes it, and a call's bytes once it ends, fails or is reset. While the slot holds the budget or more, new calls are shed. A running call fails `RESOURCE_EXHAUSTED` when a message starts arriving whose missing bytes would take the slot past the budget: it is checked once, as soon as its 5-byte prefix announces its length, so a large message fails before it arrives; a message that arrived whole is always handed over. gRPC C++ likewise turns new calls away while its resource quota is under memory pressure.
- **Seeing it:** `CallObserver::on_overload` hears each refused connection, waiting call, shed call and call past the memory budget; `grpc-compio-otel` counts them (see [observability](../observability/SKILL.md)); channelz counts shed calls as failed.

## Handlers that must finish: `shielded()`

A handler is dropped where it waits once its call ends: the client reset it, its connection broke, or its deadline passed. That suits a read; a change made in several steps would be left half done. A shielded service's handlers run on to their end instead (Dropshot's `HandlerTaskMode::Detached`, Python's `asyncio.shield`):

```rust
Server::builder()
    .add_service(ReadsServer::new(reads))                      // dropped with their caller
    .add_service(ChangesServer::new(changes).shielded())       // run on to their end
```

- **The client sees what it would see otherwise**: nothing after a reset or a broken connection, `DEADLINE_EXCEEDED` past the deadline.
- **The handler hears of it**: `request.caller_gone()` gives a `CallerGone` (`is_gone()`, `gone().await`); from then on its reads and sends fail `CANCELLED`, so a generated streaming handler ends with its next message, and a call whose caller is gone before its request message was taken never starts a generated unary or server-streaming handler. Wherever it waits for something that may never come, it should also wait for `gone()`: a handler that waits for ever keeps what it holds, and nobody ends it any more.
- **It still counts**: against `LoadShed::concurrency_limit` and the connection's limits until it ends; propagated child calls aren't cancelled with its caller. A client that resets its calls and starts new ones leaves them all running, so serve shielded services to callers you trust.
- **A shutdown waits for it**, also after its connection is gone, and cancels it once `shutdown_grace` has passed: it is no replacement for being safe in a crash. Its change may also land after the client took the call as failed and moved on, so it has to tell an old call from a new one.
- How a handler ended after its caller had gone is logged at debug level, an error of its own as one, since nobody else hears of it; a panic goes where `handler_panics` says.

A shielded service stays shielded behind an interceptor: `InterceptedService::new(ChangesServer::new(changes).shielded(), audit)`, with an `Interceptor` type or an async closure (a generated `with_interceptor` serves its implementation unshielded). A hand-written `Service` opts in with `fn is_shielded(&self) -> bool { true }`, and finds the token in `Call::extensions()`.

## When a handler panics

A panic in a handler never reaches the client as success. The call ends `UNKNOWN` with "Unexpected error in RPC handling" (what gRPC C++ answers when a handler throws). The panic is logged with `tracing::error!` (the method and the panic message), and the panic hook still prints it. What happens next is the server's choice:

```rust
use grpc_compio::server::{HandlerPanics, Server};

// The default: the slot goes on serving every other call.
Server::builder().handler_panics(HandlerPanics::Answer);

// Fail fast: after answering, the panic resumes on the slot, so that
// slot's `serve` future panics with it. For state a panic may leave
// half-updated.
Server::builder().handler_panics(HandlerPanics::Propagate);
```

- `Answer` keeps serving, as gRPC C++ and tonic do. grpc-go instead crashes the process, unless a recovery interceptor catches the panic.
- With `Propagate`, run `serve` as the slot's main future, and a panic stops that slot with its connections. Catching it around `serve` (`AssertUnwindSafe(serve).catch_unwind()`) gets the handler's panic payload.
- The same applies on HTTP/2 and HTTP/3, on every slot, on compio and on compio-sim.
- To answer with a status of your own instead, catch the panic in the handler (or in a wrapping `Service`) with `futures_util::FutureExt::catch_unwind`, and return that status.

## See also

- [architecture](../architecture/SKILL.md): flow control, deadlines and cancellation inside a call.
- [client](../client/SKILL.md): the other end of these settings.
- [http-server](../http-server/SKILL.md): plain HTTP/1.1 services (`/metrics`, status pages) beside a gRPC server on a slot.
