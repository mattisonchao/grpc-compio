---
name: performance
description: Tune grpc-compio for throughput, latency and memory (slots, io_uring or polling, HTTP/2 windows and frames, read buffers, HTTP/3, slot routing, limits), and measure the effect with the benchmarks. Use when a grpc-compio service is slower or larger than expected, or before changing a setting for speed.
---

# Performance tuning

Measure first, then change one setting at a time and measure again. The defaults suit a server with a few slots on a local network. Most services need only the first two sections.

## Measure

- `just bench` runs unary, server streaming and ping-pong at several sizes and concurrencies, against tonic on the same machine, and writes [benches/RESULTS.md](../../benches/RESULTS.md): QPS, p50/p99/p999 latency and server peak memory. The grpc-compio binaries also take `--transport h3`, `--routing hop|steer` and `--connections N` (see [testing](../testing/SKILL.md#benchmarks)).
- `just bench-regress BASE HEAD` compares two builds in paired rounds and says whether a change is past the noise.
- The nightly job keeps a history on the `bench-data` branch of the repository (`history.jsonl`, `RESULTS.md`), measured on GitHub runners.

Know your noise before you trust a number. Run the same build against itself (`just bench-regress DIR DIR`) and read the spread. On the shared 18-CPU VM the numbers below come from (load average 30 to 90), throughput in an A/A run spread from 0.93 to 1.08 of itself, and p99 from 0.70 to 1.27. A single run on a loaded machine can be off by a factor of two. Compare medians over paired rounds, never two single runs.

## Slots

A grpc-compio server runs one compio runtime per slot and keeps each connection on the slot that accepted it. Nothing crosses slots on the request path unless you route calls (below).

- Serve with [`PerSlot::new(n).serve(|slot| [server.listen(addr)])`](../server/SKILL.md): one thread, runtime and `SO_REUSEPORT` listener per slot, and the kernel spreads new connections over them. Start with one slot per physical CPU you give the service, and fewer when something else shares the machine.
- Connections, not calls, are spread over slots. A server with fewer client connections than slots leaves slots idle: one client with one channel lands on one slot. Clients that need more of the server open more channels (`--connections` in the benchmarks), or use a [`SlotAwareChannel`](../slot-routing/SKILL.md).
- Clients are per slot too: make one `Channel` per client slot and share it among that slot's tasks. A `Channel` is `!Send` and never crosses threads.

## io_uring or polling

With the default `io-uring` and `polling` features, compio uses io_uring on Linux where the kernel allows it, and falls back to polling (epoll) otherwise. macOS uses kqueue.

- Prefer io_uring (Linux 5.19 or later for everything grpc-compio uses: provided buffers need it). Container runtimes' default seccomp profiles often block io_uring, and compio then falls back to polling. That is correct, but slower and larger: check which one a server runs on before comparing numbers across machines.
- Build one driver only with `default-features = false` and `io-uring` or `polling` (see [cargo features](../reference/cargo-features.md)).

## Memory per connection

On io_uring, connections read into the runtime's provided-buffer pool (an io_uring buffer ring) instead of a read buffer of their own, so an idle connection holds no read buffer.

- Measured (2 server slots, unary 1 KiB, 16 calls in flight, 32 to 2048 connections): server memory grew 77.1 KiB per connection before the pool and 68.7 KiB after (-8.4 KiB). The pools cost about 1.8 MiB in all (2 slots × 128 × 8 KiB). Break-even is near 110 connections per slot: below that, the pool is a small fixed cost.
- Runtimes grpc-compio starts (`PerSlot::serve`, `rt::block_on`) get 128 buffers of 8 KiB per slot. A runtime you build yourself keeps compio's default of 8 buffers. That is enough for a client; for a server with many busy connections, size the pool with `ProactorBuilder::buffer_pool_size` (and `buffer_pool_buffer_len`). When the pool is empty, a read falls back to a buffer of its own, so a small pool costs allocations, never errors.
- Most of the remaining per-connection memory is HTTP/2's: the windows (below) bound how much a peer may make a connection buffer, and `max_concurrent_streams` bounds the streams.

## HTTP/2 flow control and frames

- Windows: the stream window is 1 MiB and the connection window 16 MiB by default (`initial_stream_window_size`, `initial_connection_window_size`, on `Server` and `Endpoint`). A stream can't have more than its window in flight, so on a long, fast link a stream window below the bandwidth-delay product caps a single stream's throughput. Raise it for large messages over long distances. Lower it to bound the memory a slow reader can pin.
- `http2_adaptive_window(true)` (off by default) grows windows from a bandwidth-delay estimate, up to 16 MiB per stream. Turn it on when the same service talks to both near and far peers. It never shrinks a window below its configured size.
- `max_frame_size` (16 KiB by default) caps the frames the server accepts. Larger frames mean fewer frame headers and writes for large messages, at the cost of head-of-line blocking between streams on one connection.
- Large messages and streams are where grpc-compio is weakest today: tonic was ahead on 64 KiB unary at 16 in flight and on server streaming in the last [RESULTS.md](../../benches/RESULTS.md). Small unary and ping-pong calls are where grpc-compio is ahead (1.5 to 2.2 times tonic at 16 to 256 in flight). Measure your own message sizes.

## HTTP/3

HTTP/3 (`http3` feature, `Endpoint::http3(true)`, `Server::http3(true)` under `PerSlot`) avoids TCP head-of-line blocking between streams and survives client address changes. QUIC always encrypts, in user space, packet by packet.

- Measured on the shared VM over loopback (2 slots, 1 KiB messages, 16 in flight, 12 interleaved runs each, median and range): unary 57 k QPS over HTTP/3 (43 to 74 k) against 60 k over cleartext h2 (39 to 185 k), and ping-pong 117 k (49 to 152 k) against 98 k (57 to 211 k). Over loopback, no difference shows at this noise level. Encryption's cost and loss recovery show on real networks, so measure there before you choose.
- Use it for lossy or mobile networks and for clients that change address. Inside a data center, h2 is the simpler default.
- HTTP/3 connection IDs name their slot, so each connection stays on one slot (on by default; `http3_steering`).

## Slot routing

Routing runs each call on the slot that owns its key (`Server::slot` and `route_by`), for state that must live on one slot. A call that arrives on another slot is handed over, which costs a hop.

- Measured (2 slots, unary, 256 in flight, keys spread over both slots, 16 runs): a plain client, whose calls hop when they land on the wrong slot, got 61 k QPS with p99 14.0 ms. A [`SlotAwareChannel`](../slot-routing/SKILL.md), which steers each key's calls to its owner slot, got 79 k QPS (+31%) with p99 7.5 ms (about half).
- So route only state that needs it, and give clients that send keyed calls a `SlotAwareChannel` running the server's router.

## Limits that protect latency

Overload makes every call slow. Limits make some calls fail fast instead.

- `max_connections` caps connections per slot, and `concurrency_limit_per_connection` with `queue_limit_per_connection` cap the calls running and waiting on each connection.
- `load_shed(true)` answers calls past the limits with `RESOURCE_EXHAUSTED` at once instead of queueing them.
- `max_concurrent_streams` is the HTTP/2 limit clients must respect: a client doesn't open a stream past it.
- `timeout` on `Server` and on `Endpoint` bounds calls with no deadline of their own.

## Zero-copy sends

`tcp_tx_zerocopy(threshold)` on `Server` and `Endpoint` (off by default) sends writes of at least `threshold` bytes with io_uring `SEND_ZC`, as gRPC C++'s `GRPC_ARG_TCP_TX_ZEROCOPY_ENABLED`. C++ suggests 16 KiB.

- What it saves: the kernel's copy of each large write. grpc-compio still copies the bytes once into a buffer of their own, as it does into its write buffer without zero-copy, and the kernel holds that buffer until the peer acknowledges the data. A few such buffers per connection wait at once; past that, the next large write waits.
- Where it helps: large messages (well past 16 KiB) over a real network interface, when the sender's CPU is the limit. Over loopback, and to local containers over veth, Linux copies the data anyway, so it gains nothing there and costs a little.
- What was measured: nothing yet. The benchmarks run client and server on one machine over loopback, which can't show the gain, and CI runners don't give two hosts. Measure it between two of your own machines before you turn it on.
- Needs io_uring with `SEND_ZC` (Linux 6.0 or later). Elsewhere, writes go the ordinary way. TCP only: not HTTP/3 or Unix sockets.

## TCP

`tcp_nodelay` is on by default (on `Server` and `Endpoint`), as gRPC expects: grpc-compio writes whole frames, and Nagle's delay only adds latency. Keep-alives (`tcp_keepalive*`, `http2_keepalive_*`) cost a little traffic and find dead peers. Neither affects throughput.

## Checklist

1. Get a baseline with `just bench` (or your own load), and read its noise with an A/A run.
2. One `PerSlot::serve` slot per CPU the service owns, and enough client connections to reach every slot.
3. Make sure the server runs on io_uring, not polling.
4. For many connections, check memory per connection and the buffer pool's size.
5. For large messages over long links, raise or adapt the windows.
6. Route by key only where the state needs it, with `SlotAwareChannel` clients.
7. Set limits and load shedding before the load arrives.
