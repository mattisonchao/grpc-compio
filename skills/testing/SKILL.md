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
| `COMPIO_SIM_SEEDS` | How many seeds each `rt::test` runs | 4 (`just sim-test` passes 64) |
| `COMPIO_SIM_FIRST_SEED` | The first seed | 0 |
| `COMPIO_SIM_SEED` | Run this one seed only (replay) | unset |
| `COMPIO_SIM_CHECK_DETERMINISM` | Run each seed twice and fail where the runs differ | off (`just sim-test` sets it) |

From the repository root:

```sh
just sim-test                  # every test, 64 seeds each, each seed twice
just sim-test 1000             # 1000 seeds
just sim-replay 10 keepalive   # seed 10, tests matching "keepalive"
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

Run it with `RUSTFLAGS="--cfg compio_sim" cargo test`. Your crate must build on the compio that compio-sim runs: take `compio` under `[target.'cfg(not(compio_sim))'.dependencies]` and `compio-dst` (same version, `-dst.1`) under `[target.'cfg(compio_sim)'.dependencies]`, as grpc-compio's manifests do, with `compio-sim` as a dev-dependency there. It should declare the cfg with `[lints.rust] unexpected_cfgs = { level = "warn", check-cfg = ["cfg(compio_sim)"] }`. Tips:

- Make sockets and files through compio or `grpc_compio::rt`. `std::net`, `socket2` and `std::fs` reach the real machine; under the cfg, `Listener::bind` skips `ListenerOptions::configure`, and an HTTP/3 server takes a compio socket through `serve_http3_with_compio_socket` (or binds its own with `serve_http3_with_shutdown`) rather than a std one through `serve_http3_with_socket`. Files that belong to the host (certificates, bootstrap files, key and binary logs) go through `rt::on_the_real_disk`, which runs them outside the simulation.
- compio-sim runs no OS threads. Run per-core work on the cores of a simulated process (`compio_sim::process::Builder::new(name).cores(n)` and `process::spawn_on_core`). Run a thread that must stay through `compio_sim::outside_simulation`, and join it there. For per-core servers, call `PerCoreServer::start` (not `serve_per_core`) inside such a process, and `wait` (not `join`).
- compio buffers writes: flush after writing to an `rt::TcpStream` by hand, as h2 does.
- Machines: `compio_sim::process::spawn(name, main)` starts a process on a machine of its own. Read its address with `process.machine().ip()`; its name resolves in DNS. `compio_sim::net::add_host` and `remove_host` change DNS answers.
- Faults: `compio_sim::net::partition(a, b)`, `heal`, `reset` and `add_latency` act on machines; `process::kill` and `restart`, and `machine::kill` and `reboot`, crash and restart them.
- `rt::test` uses compio-sim's default settings (and an hour's limit of virtual time). For others (a connect timeout, the base latency, the largest read, a longer limit), implement `compio_sim::runner::Test` and pass its `Builder` the knobs, as `crates/grpc-compio/tests/common/mod.rs` (`test_with`) does.
- TCP, Unix sockets, the in-process transport, TLS and HTTP/3 all run on compio-sim. `rt::test` seeds `fastrand`, which h3 uses, from the run.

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
