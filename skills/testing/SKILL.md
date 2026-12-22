---
name: testing
description: Test grpc-compio services on compio-sim (seeds, replay, network faults and crashes), run the cross-implementation interop matrix, and run the benchmarks. Use when writing tests for a grpc-compio service or validating grpc-compio itself.
---

# Testing

## Simulated runs on compio-sim

Build with `--cfg compio_sim` and every test runs on [compio-sim](https://github.com/mattisonchao/compio-sim), which simulates compio itself: one thread, a seeded scheduler, virtual time, and simulated machines with their own network stack and disk. grpc-compio's code is the same in both builds. Only sockets and files made through compio are simulated.

```mermaid
flowchart LR
    seed["seed"] --> sched["scheduler: which ready task runs next"]
    seed --> net["network: latency, short reads"]
    seed --> rand["random draws, TLS and QUIC included"]
    clock["virtual clock: jumps to the next timer"] --> run
    sched --> run["one interleaving, same every time"]
    net --> run
    rand --> run
    run -->|fails| report["prints: replay with COMPIO_SIM_SEED=N"]
    report --> replay["COMPIO_SIM_SEED=N reruns exactly that run"]
```

A seed decides every scheduling, network and random choice, so rerunning a seed reproduces a failure exactly. Long sleeps cost no wall time. A run fails when nothing can make progress (a deadlock or a lost wakeup), when tasks keep waking each other without time moving, and when a test is still running after an hour of virtual time.

| Variable | Effect | Default |
|---|---|---|
| `COMPIO_SIM_SEEDS` | How many seeds each `rt::test` runs | 4 (`just sim-e2e` passes 64) |
| `COMPIO_SIM_FIRST_SEED` | The first seed | 0 |
| `COMPIO_SIM_SEED` | Run this one seed only (replay) | unset |
| `COMPIO_SIM_CHECK_DETERMINISM` | Run each seed twice and fail where the runs differ | off (`just sim-e2e` sets it) |

In this repository, only the sim e2e scenarios (`tests/sim-e2e`, `grpc-compio-sim-e2e`) run on compio-sim; unit and integration tests run on real compio, and the rest of the workspace only has to build under the cfg (`just sim-lint`). From the repository root:

```sh
just sim-e2e                   # every scenario, 64 seeds each, each seed twice
just sim-e2e 1000              # 1000 seeds
just sim-replay 10 keepalive   # seed 10, scenarios matching "keepalive"
just sim-chaos 4096            # the chaos workloads only (#50), 4096 seeds, release
```

The recipes set `RUSTFLAGS` and `RUSTDOCFLAGS` to `--cfg compio_sim` and build into `target/sim`, so simulated builds don't evict normal ones. Under that cfg each manifest takes compio from the `compio-dst` crates: compio 0.19.2 with the hooks compio-sim needs, under the same library names (`compio`, `compio_io`), so the code doesn't change. Normal builds use compio itself.

## Testing your own service

`grpc_compio::rt` is the runtime seam: `spawn`, `sleep`, `timeout`, `now`, `TcpStream`, and `rt::test`. It is hidden from the docs and not part of the stable API yet, but it is what makes a test run on both.

```rust
use grpc_compio::rt;
use grpc_compio::server::{Listener, ListenerOptions, Server};

#[test]
fn says_hello() {
    // On compio: runs once. On compio-sim: once per seed.
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Server::builder().add_service(GreeterServer::new(MyGreeter::default()));
        rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();

        let client = GreeterClient::connect(format!("http://{addr}")).await.unwrap();
        let reply = client.say_hello(HelloRequest { name: "sim".into() }).await.unwrap();
        assert_eq!(reply.into_inner().message, "Hello sim!");
    });
}
```

Run it with `RUSTFLAGS="--cfg compio_sim" cargo test`. Your crate must build on the compio that compio-sim runs: take `compio` under `[target.'cfg(not(compio_sim))'.dependencies]` and `compio-dst` (same version, `-dst.2`) under `[target.'cfg(compio_sim)'.dependencies]`, as grpc-compio's manifests do, with `compio-sim` as a dev-dependency there. It should declare the cfg with `[lints.rust] unexpected_cfgs = { level = "warn", check-cfg = ["cfg(compio_sim)"] }`. Tips:

- Sockets from compio, `std::net`, socket2 and `grpc_compio::rt` are all the simulated machine's (from compio-sim 0.3), so a test binds them the way an application does: `ListenerOptions::configure` runs, and an HTTP/3 server takes a std socket through `serve_http3_with_socket`. A blocking call that waits for another task (a std `connect` to a listener on the same thread) is an escape: hand the socket to compio with `from_std` first. `std::fs` reaches the real machine. Files that belong to the host (certificates, bootstrap files, key and binary logs) go through `rt::on_the_real_disk`, which runs them outside the simulation.
- compio-sim runs no OS threads. Run per-slot work on the cores of a simulated process, one slot per core (`compio_sim::process::Builder::new(name).cores(n)` and `process::spawn_on_core`). Run a thread that must stay through `compio_sim::outside_simulation`, and join it there. For per-slot servers, call `PerSlot::start` (not `PerSlot::serve`) inside such a process, and `wait` (not `join`).
- compio buffers writes: flush after writing to an `rt::TcpStream` by hand, as h2 does.
- Machines: `compio_sim::process::spawn(name, main)` starts a process on a machine of its own. Read its address with `process.machine().ip()`; its name resolves in DNS. `compio_sim::net::add_host` and `remove_host` change DNS answers.
- Faults: `compio_sim::net::partition(a, b)`, `heal`, `reset` and `add_latency` act on machines; `process::kill` and `restart`, and `machine::kill` and `reboot`, crash and restart them.
- `rt::test` uses compio-sim's default settings (and an hour's limit of virtual time). For others (a connect timeout, the base latency, the largest read, a longer limit), implement `compio_sim::runner::Test` and pass its `Builder` the knobs, as `crates/grpc-compio/tests/common/mod.rs` (`test_with`) does.
- TCP, Unix sockets, the in-process transport, TLS and HTTP/3 all run on compio-sim. `rt::test` seeds `fastrand`, which h3 uses, from the run.

### One test, both runtimes

`rt::test` takes a closure, not a future: on compio-sim it is called once per seed, so build every piece of state inside it. Most tests need nothing else. Where the two runtimes need different setup, branch on the cfg and keep the assertions shared:

```rust
// The server's address: loopback on compio, a machine of its own on compio-sim.
#[cfg(not(compio_sim))]
async fn start_server() -> SocketAddr { /* bind 127.0.0.1:0 and spawn */ }

#[cfg(compio_sim)]
async fn start_server() -> SocketAddr {
    let server = compio_sim::process::spawn("server", async { /* bind 0.0.0.0:50051, serve */ });
    SocketAddr::new(server.machine().ip(), 50051)
}
```

- A test that can't run on one runtime says why in a comment next to its `#[cfg(not(compio_sim))]` (or `#[cfg(compio_sim)]`), so the gap is found again when compio-sim closes it.
- `rt` is how tests reach the runtime, but it isn't a stable API yet: what each item does and which are settled is in the `grpc_compio::rt` module docs (hidden from docs.rs; read them in `crates/grpc-compio/src/rt/mod.rs`).
- An escape fails the run on compio-sim: a `std::fs` file outside `rt::on_the_real_disk`, a `std::thread`. A delay measured on the wall clock (`std::thread::sleep`) doesn't move virtual time.

### Clusters of gRPC nodes

`grpc_compio::rt::sim` (compio-sim only, with the `client` and `server` features) is the gRPC layer over compio-sim. `Cluster` starts gRPC server nodes, each a process on a machine of its own named `<name>-<i>`, which resolves in DNS:

```rust
use grpc_compio::rt::{self, sim::Cluster};

rt::test(|| async {
    let cluster = Cluster::builder()
        .nodes(3)          // node-0..node-2 unless .name("kv")
        .start(|node| async move {
            // Runs at every boot of the node, once per slot: fresh memory, same disk.
            Server::builder().add_service(KvServer::new(Kv::open(node.index()).await))
        })
        .await
        .unwrap();         // returns once every node serves
    let all = cluster.channel_all();   // round-robin over the nodes
    let one = cluster[0].channel();

    cluster[0].kill();                 // crash: the process dies, machine and disk stay
    cluster[0].restart();
    cluster[0].serving().await;
    cluster.isolate(&cluster[1]);      // partition, heal, heal_all, add_latency take nodes
    cluster.heal_all();
    cluster[2].shutdown(Duration::from_secs(5)).await.unwrap(); // GOAWAY drain, then down
});
```

- `Node` also has `power_off`/`power_on` (power loss: unsynced writes are lost, sockets vanish without a FIN), `wipe` (a new, empty disk), `boots()`, `is_up()` and `is_serving()`. The factory's `NodeCx` has the node's `index`, `name`, `addr`, `peers`, `peer_uri(i)`, `slot` and `boot`.
- `cluster.spawn_client(name, future)` runs a client on a machine of its own, so it can be partitioned from the nodes (`cluster.partition(&client, &cluster[0])`); `isolate_from_clients` cuts a node off from the test body and the clients.
- `.slots(n)` gives each node n slots, each serving its own router on the node's port with `SO_REUSEPORT`; `.datacenters(n)` spreads the nodes over datacenters.
- For compio-sim's `TestSpec`, where the seed draws the cluster and fault workloads break it: `sim::serve(port, |member| async { router })` is a `ClusterSpec::class` main, and `sim::channel_to(&peers, port)` a round-robin channel for a workload.

#### RPC faults

`rt::sim::fault` injects gRPC-level faults at named sites in the client and the server, for the rest of one simulation:

```rust
use grpc_compio::rt::sim::fault::{self, Fault, Rule, Site};

// The second Put that node 1 receives fails UNAVAILABLE, once.
fault::inject(
    Rule::new(Site::ServerCall, Fault::Status(Status::unavailable("injected")))
        .method("/kv.Kv/Put")
        .on(&cluster[1])
        .after(1)
        .times(1),
)?;
fault::chaos(0.05)?;   // a seeded random fault at every RPC site (`Site::RPC`), 5% of the time
fault::chaos_on([Site::Read, Site::ClientPick], 0.01)?;   // or at the sites you pick
fault::clear();
```

| Site (name) | Faults |
|---|---|
| `ClientCall` (`grpc.client.call`), before the call picks a connection: it never reaches a server | `Status`, `Delay`, `Stall` |
| `ClientMessage` (`grpc.client.message`), before each request message | `Status`, `Delay` |
| `ServerCall` (`grpc.server.call`), before the handler | `Status`, `Delay`, `Reset(h2 code)`, `Stall` |
| `ServerMessage` (`grpc.server.message`), each request message the handler reads | `Status`, `Reset` |
| `ServerConnection` (`grpc.server.connection`), on accept, before HTTP/2 | `Delay`, `Reset` (close), `Stall`, `GoAway` |
| `ClientConnect` (`grpc.client.connect`), a TCP or QUIC dial | `Io(kind)`, `Delay`, `Stall` |
| `ServerAccept` (`grpc.server.accept`), the listener's next accept; a temporary kind makes the server back off and retry, another kind ends `serve` | `Io(kind)` |
| `Read` / `Write` (`grpc.transport.read` / `.write`), each TCP or Unix socket read or write | `Io(kind)`, `Short` (one byte at a time) |
| `Timer` (`grpc.timer`), each `rt` timer: it fires late | `Delay` |
| `TlsHandshake` (`grpc.tls.handshake`), client or server | `Io(kind)`, `Delay`, `Stall` |
| `ClientStream` (`grpc.client.stream`), a response head arriving over HTTP/2 or HTTP/3: reset as by the server, or GOAWAY | `Reset(h2 code)`, `GoAway` |
| `ClientPick` (`grpc.client.pick`), the LB pick: fail-fast calls fail, wait-for-ready ones queue | `Status` |
| `ClientAttempt` (`grpc.client.attempt`), a retry or hedge before its stream opens | `Status`, `Delay` |
| `XdsUpdate` (`grpc.xds.update`), an xDS update: its resources are rejected (NACK) | `Status` |
| `ServerShutdown` (`grpc.server.shutdown`), an HTTP/2 connection starting to drain: closed at once instead | `Reset` |

- `inject` refuses a fault the site doesn't take. `probability(p)` draws from the seed, so a run replays.
- Each site is a compio-sim `buggify` failpoint of the same name, read only once a rule exists: until then it draws nothing from the seed, so adding sites leaves existing seeds as they were. Normal builds contain no fault code. A rule whose site the run never reaches fails the run, as forcing a failpoint does.

#### Timing in virtual time

`rt::sim::timing` records gRPC timing in virtual time, from `timing::record()` until the recorder is dropped:

- `attempts(method)`: each client attempt, with its `kind` (`First`, `Retry`, `Hedge` or `Transparent`), `previous`, start, end, deadline and status.
- `arrivals(method)`: each call reaching a server, with its `grpc-timeout` and `grpc-previous-rpc-attempts`.
- `pings()`: keep-alive PINGs sent, acked and received, by side.

Checks against the recordings:

```rust
let recording = timing::record();
// ... calls ...
let attempts = recording.attempts("/kv.Kv/Put");
// Each retry's wait, after the attempt before it ended: min(initial * multiplier^n, max) ± 20% jitter.
timing::assert_backoff(&attempts, Backoff::new(ms(100), 2.0, secs(1)))?;
// Each hedge starts one hedgingDelay after the attempt before it, or when an earlier attempt fails.
timing::assert_hedging(&attempts, ms(500))?;
// The calls a server made while serving `outer` end no later than it.
timing::assert_deadline_propagated(&outer_arrival, &recording.attempts("/kv.Kv/Get"))?;
let gaps = timing::intervals(recording.pings().iter().map(|p| p.at));
```

Recordings are independent of each other and last one simulation. Without a recording, the hooks do nothing.

#### Streaming stress

`rt::sim::stress` runs long, flow-controlled streams against `stress::service()` and checks their invariants:

```rust
Server::builder().initial_stream_window_size(4096).add_service(stress::service())   // on the nodes
let report = Stress::new(Kind::Bidi)       // Bidi, ClientStream or ServerStream
    .streams(8).messages(200).size(16 * 1024)
    .slow_reader(Duration::from_millis(20)) // the receiving side reads slowly: flow control stalls
    .deadline(Duration::from_secs(60))
    .run(&channel).await;
report.check()?;  // StressError
```

`check` asserts these invariants:

- Every stream ended with a status within its deadline.
- No stream lost, duplicated or reordered a message, or got another stream's.
- A stream that ended OK carried all of its messages.
- A stream that failed carried a prefix of them, with no gaps.

Run it under partitions, crashes, latency or `fault::chaos`. The scenarios are `stress::` in the sim-e2e crate (tests/sim-e2e), and `just sim-stress [seeds]` runs them.

Let the servers' side of interrupted streams end (at their deadlines) before the test returns. A simulation torn down with streams still open drops their tasks after their connections, which trips a debug assertion in h2.

#### Endpoints that change mid-run

- **`rt::sim::Endpoints`** is a fake resolver. Its channels follow the endpoints as the test changes them: `set`, `add`, `remove`, `reweight` (read by `ring_hash`), and `fail`, which keeps the last good resolution. `endpoints.channel(service_config_json)` builds a channel with that load-balancing policy.
- **`grpc_compio_xds::sim::ControlPlane`** is an xDS management server on a simulated node of its own. It needs grpc-compio-xds's `control-plane` feature. Change the scenario mid-run with `service`, `lb_policy`, `set_endpoints` (`Locality::new(zone).weight(w).priority(p).endpoint(node)`), `reweight`, `drain_locality` and `remove_endpoint`; every client follows. `plane.channel("svc")` is a channel to `xds:///svc`. `plane.node()` crashes or restarts it, and clients keep their config while it is down.

#### Linearizability of RPC histories

`rt::sim::history::RpcHistory` records each call as an operation of compio-sim's linearizability `History`, so compio-sim's checker can judge the service:

```rust
use compio_sim::linearizability::{KvOp, KvRet};
use grpc_compio::rt::sim::history::RpcHistory;

let history: RpcHistory<KvOp<String, u64>, KvRet<u64>> = RpcHistory::new(); // clones share it
// Returns the call's own result. Ok completes the operation with `ret`; an error leaves it open.
history.call(client, KvOp::Write(key, v), kv.put(request), |_| KvRet::Write).await;
history.call(client, KvOp::Read(key), kv.get(request), |r| KvRet::Read(r.get_ref().value)).await;
history.check_kv()?;            // or history.check(model) for any compio-sim Model
```

A failed call may have taken effect, so it stays open. The exception is a call that surely never reached a server, which fails out of the history. `history::is_unsent(&status)` says when that is: the channel failed before any request went out (a refused connection, a failed pick, the `grpc.client.call` fault). That mark exists only under `--cfg compio_sim`. It is never sent, and a status built anew or read from the wire never has it. Write unique values, so the checker stays fast.

### Seeds, replay and sharding

```mermaid
flowchart LR
    ci["just sim-e2e / CI fails"] --> msg["prints the test and its seed"]
    msg --> replay["just sim-replay SEED TEST"]
    replay --> fix["fix, then just sim-e2e again"]
```

- A failing seed prints its test and seed. `just sim-replay <seed> <filter>` reruns exactly that run; add `-- --nocapture` and log with `rt::now()` to see what happened when.
- `just sim-e2e` and `just sim-shard` set `COMPIO_SIM_CHECK_DETERMINISM=1` unless it is already set (`=0` runs each seed once; the 64-seed CI run and the nightly sweep keep the check): each seed runs twice, and a difference fails the test as a replay mismatch. A mismatch means something outside the seed decided the run (an escape, a thread, the wall clock).
- `just sim-shard <first> <seeds>` runs seeds `first..first+seeds`. The nightly deep sweep is 10,000 seeds in shards; locally, add `--release` for many seeds, such as `just sim-shard 0 200 --release`.

### Known gaps

What compio-sim doesn't simulate yet, and the tests that stay on real compio because of it:

- **OS threads.** `PerSlot::serve`, `PerSlot::serve_with` and `PerSlotServer::join`, and any test that runs two real runtimes on two threads (a restart through `PerSlot::serve`, the authorization file watcher across slots, health shared by two slots). Use `PerSlot::start` and `wait` on simulated cores instead where you can.
- **HTTP/3 steering tests, not ported yet.** compio-sim 0.3 runs `SO_REUSEPORT` steering programs (`SO_ATTACH_REUSEPORT_CBPF`) and NAT rebinding of a UDP peer, but the HTTP/3 rebinding tests still run on OS threads, so they run on compio only until they are ported (#27).
- **Unix peer credentials.** compio-sim's Unix sockets carry none, so `Request::peer_cred()` is `None` under the cfg; the test checks the real uid and pid on compio only.
- **Abstract Unix sockets and vsock.** compio-sim has neither, so binding or dialing them fails with `Unsupported` under the cfg; their call tests run on compio only (vsock where the host has it).

## Interop

`just interop` builds grpc-compio's interop client and server (`interop/compio`) and runs every client against every server, in both directions, against gRPC C++, grpc-go, tonic and the grpc crate, using gRPC's [interop test cases](https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md). It prints a table of passes and failures.

Build the official implementations first (pinned in `interop/versions.env`; outputs go to `interop/.cache/`):

```sh
scripts/interop/build-go.sh      # needs Go
scripts/interop/build-rust.sh    # needs cargo, cmake and a C++ compiler
scripts/interop/build-cpp.sh     # needs Docker; slow the first time
just interop                     # the whole matrix
scripts/interop/run.sh -s localhost:10000 --compio-client   # our client against one running server
```

`run.sh --list` prints the cases by group, `--cases` runs chosen ones, `--help` shows the rest. Implementations that aren't built are skipped.

The matrix covers unary and every streaming kind, empty and large messages, metadata, status codes and messages, unimplemented methods and services, cancellation and timeouts, soak runs, connection scaling, compression and ORCA load reports. Known skips:

- Cases a side doesn't implement at its pinned version are skipped, not failed (for example, grpc-rust's clients have no compression or soak cases).
- `per_rpc_creds` and the Google credential cases need TLS and Google Cloud credentials.
- `cacheable_unary` needs a caching proxy; no client here runs it.

`scripts/interop/fetch-h2spec.sh` fetches h2spec to check the server's HTTP/2 conformance. Details: [interop/README.md](../../interop/README.md).

## Benchmarks

`just bench` runs `benches/run.sh`: unary, server streaming and ping-pong at several message sizes and concurrencies, against tonic on the same machine, and writes [benches/RESULTS.md](../../benches/RESULTS.md) (QPS, p50/p99/p999 latency, server peak memory). Tune it with environment variables such as `THREADS=4`, `DURATION=1`, `RPCS="unary ping-pong"`, `SIZES`, `CONCURRENCY` and `FRAMEWORKS`.

The grpc-compio binaries also take `--transport h3` (HTTP/3, with a self-signed certificate the server writes to `--tls-dir`), `--routing hop|steer` (slot routing by a `bench-key` header: `hop` with a plain `Channel`, so most calls hop between server slots, `steer` with a `SlotAwareChannel`) and `--connections N` (channels per client slot, for memory per connection).

`just bench-regress BASE_BIN HEAD_BIN` runs `benches/regress.sh`, which compares two builds of `compio-server` and `compio-client` in paired, interleaved rounds on one machine (`ROUNDS=8` by default). It flags a workload when the median head/base ratio is past the threshold (throughput 10% lower, or p99 25% higher) and a one-sided sign test over the rounds agrees (p <= 0.05: at least 7 of 8 rounds worse). Pairing inside a round cancels most of a shared machine's drift. Still, on a loaded machine, read the spread of an A/A run (the same build on both sides) before trusting a verdict. The nightly workflow (`bench-nightly.yml`) runs it on a GitHub runner, from the last night's head to today's, along with `just bench` and the C++ scenarios (`just bench-qps`). It appends the results to the `bench-data` branch and opens an issue labeled `performance-regression` when a workload regresses.
