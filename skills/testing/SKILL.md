---
name: testing
description: Test grpc-compio services under the deterministic simulator (seeds, replay, network faults), run the cross-implementation interop matrix, and run the benchmarks. Use when writing tests for a grpc-compio service or validating grpc-compio itself.
---

# Testing

## The deterministic simulator

Build with `--cfg grpc_compio_sim` and grpc-compio swaps compio for a deterministic runtime: one thread, a seeded scheduler, virtual time and an in-memory network. The same code and tests run under both.

```mermaid
flowchart LR
    seed["seed"] --> sched["scheduler: which ready task runs next"]
    seed --> net["network: latency, partial reads"]
    seed --> rand["rt random choices"]
    clock["virtual clock: jumps to the next timer"] --> run
    sched --> run["one interleaving, same every time"]
    net --> run
    rand --> run
    run -->|fails| report["prints: replay with GRPC_COMPIO_SIM_SEED=N"]
    report --> replay["GRPC_COMPIO_SIM_SEED=N reruns exactly that run"]
```

A seed decides every scheduling and network choice, so a seed is one interleaving: rerunning it reproduces a failure exactly. Long sleeps cost no wall time. If the main task can't progress and no timer is pending, the run panics with "simulation stalled", which catches deadlocks and lost wakeups.

| Variable | Effect | Default |
|---|---|---|
| `GRPC_COMPIO_SIM_SEEDS` | How many seeds each `rt::test` runs | 64 |
| `GRPC_COMPIO_SIM_FIRST_SEED` | The first seed | 0 |
| `GRPC_COMPIO_SIM_SEED` | Run this one seed only (replay) | unset |

From the repository root:

```sh
just sim-test            # every test, 64 seeds each
just sim-test 1000       # 1000 seeds
just sim-replay 10 keepalive   # seed 10, tests matching "keepalive"
```

The recipes set `RUSTFLAGS="--cfg grpc_compio_sim"` and build into `target/sim`, so simulator builds don't evict normal ones.

## Testing your own service

`grpc_compio::rt` is the runtime seam: `spawn`, `sleep`, `timeout`, `now`, `TcpStream`, and `rt::test`. It is hidden from the docs and not part of the stable API yet, but it is what makes a test run on both runtimes.

```rust
use grpc_compio::rt;
use grpc_compio::transport::{Listener, ListenerOptions, Server};

#[test]
fn says_hello() {
    // On compio: runs once. Under the simulator: once per seed.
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

Run it with `RUSTFLAGS="--cfg grpc_compio_sim" cargo test`. Tips:

- Code under test should use `grpc_compio::rt` for tasks and time, not compio directly: compio isn't running under the simulator.
- Simulator-only tests go behind `#[cfg(grpc_compio_sim)]`; declare the cfg with `[lints.rust] unexpected_cfgs = { level = "warn", check-cfg = ["cfg(grpc_compio_sim)"] }`.
- `rt::sim::run(seed, Config::default(), fut)` runs one seed directly; `Config` sets latency (default 50 µs to 2 ms), `max_read_chunk` (16 KiB), `socket_buffer` (256 KiB) and `time_limit` (1 h virtual).
- Faults: `rt::sim::spawn_on_host(ip, fut)` puts tasks on a simulated host; `rt::sim::net::partition(a, b)`, `heal(a, b)` and `reset_host(ip)` break the network; `register_host(name, ips)` answers DNS.
- TCP, Unix sockets, the in-process transport and TLS all run under the simulator. HTTP/3 does not: calls on an HTTP/3 endpoint fail `UNAVAILABLE`.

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
