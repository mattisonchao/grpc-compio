---
name: architecture
description: How grpc-compio works inside, in diagrams: slots, the life of a server and a client call, flow control, deadlines and shutdown, the owner model and the crate map. Use when reasoning about behaviour or performance.
---

# Architecture

How grpc-compio works, and what you can rely on when you build on it.

## Slots

```mermaid
flowchart LR
  subgraph slot0["slot 0: thread + compio runtime"]
    l0["SO_REUSEPORT listener"] --> c0["connections"] --> h0["handlers"]
  end
  subgraph slot1["slot 1: thread + compio runtime"]
    l1["SO_REUSEPORT listener"] --> c1["connections"] --> h1["handlers"]
  end
  kernel["kernel spreads connections"] --> l0
  kernel --> l1
  slot0 <-->|"hand-off (slot routing only)"| slot1
```

compio runs one runtime per thread, and `Slots` starts one thread per slot, each binding its own socket on the same port with `SO_REUSEPORT` (Linux spreads connections across them; `ListenerOptions::reuse_port` does the same by hand). A connection stays on the slot that serves it for its whole life (on a routed server, a connection that opens with `CONNECT slot-K` is served on slot K, chosen before TLS and HTTP/2 start): its HTTP/2 state, its calls and their handlers all run there. Handlers are plain `async fn` with no `Send` bound, so they can keep per-slot state in `Rc` and `RefCell` without locks. Nothing on the request path is shared between slots; with `route_by` set, one slot hands a call to another, and that is the only traffic between them. `Status` is still `Send + Sync`, so results can cross slots when your application wants. Details: [slot routing](../slot-routing/SKILL.md).

## Life of a call on the server

```mermaid
sequenceDiagram
  participant C as Client
  participant A as Accepting slot
  participant O as Owner slot
  participant H as Call task
  C->>A: TCP connect, TLS if set, HTTP/2 handshake
  C->>A: HEADERS of a new stream
  A->>A: check head, else Trailers-Only refusal
  A->>A: deadline = min of grpc-timeout and Server timeout
  A-->>O: hand-off when route_by names another slot
  O->>O: find service by /package.Service/ path
  O->>H: spawn the call on this slot
  H->>H: service checks grpc-encoding and method
  H->>C: response headers, then messages
  H->>C: trailers with grpc-status
```

The head checks (`server/head.rs`) run in grpc-go's order, and a bad head gets the HTTP status and gRPC code grpc-go would give: more than one `host`, a missing or non-gRPC `content-type` (415), a malformed `grpc-timeout` or a `-bin` value that isn't base64, no `:authority` or `host`, a method other than `POST` (405), and a zero timeout (`DeadlineExceeded`). Then slot routing may hand the call, unread, to the slot that owns its key; the connection stays on the accepting slot, which passes the frames on. On the slot that runs it, an unknown service ends with `Unimplemented` at once; the generated service answers an unknown method with `Unimplemented` and an unsupported `grpc-encoding` itself. The call runs as its own task. A call that ends before sending a message gets one header block (Trailers-Only). Details: [server](../server/SKILL.md), [streaming](../streaming/SKILL.md).

## Life of a call on the client

```mermaid
sequenceDiagram
  participant G as Generated client
  participant Ch as Channel
  participant P as Picker snapshot
  participant S as Subchannel
  participant N as Connection
  G->>Ch: call path with metadata
  Ch->>Ch: deadline from grpc-timeout or Endpoint timeout
  Ch->>P: pick a ready subchannel, or queue
  P->>S: picked backend
  S->>N: pick a connection, or dial and wait
  N->>N: open a stream, retried once after GOAWAY
  G->>N: request messages
  N->>G: response headers and messages
  N->>G: trailers become the Status
```

A `client::Channel` is an `Rc` that belongs to its slot (`!Send`); make one per slot. Calls never wait on the channel's owner: they read the latest picker snapshot and pick synchronously, and wait only when it says to queue. A subchannel keeps connections to one address and opens more when every one is at the server's `SETTINGS_MAX_CONCURRENT_STREAMS`, up to `Endpoint::max_connections_per_address`. A stream the server refuses is retried transparently while the call has sent at most 64 KiB. Dropping a call resets its stream with `CANCEL`. Details: [client](../client/SKILL.md).

## Flow control

```mermaid
flowchart LR
  net["DATA frames"] -->|"read at once"| buf["call buffer"]
  buf -->|"handler takes a message"| rel["window given back"]
  rel -->|"WINDOW_UPDATE"| peer["peer sends more"]
  buf -.->|"message larger than the window"| rel
```

Request data is read off the connection as it arrives, but the HTTP/2 window goes back to the peer only when the handler takes a message (the client does the same with responses). So a handler that stops reading holds back only its own stream, after one stream window; other calls on the connection keep flowing. While a handler waits for a message still arriving, that message's bytes are given back too, so a message larger than the window still arrives. Defaults on both `server::Server::builder()` and `client::Endpoint`: 1 MiB per stream and 16 MiB per connection (`initial_stream_window_size`, `initial_connection_window_size`), so about 15 stalled streams fill a connection.

## Deadlines, cancellation and shutdown

- A server call's deadline is the client's `grpc-timeout`, capped by `Server::timeout` if set; handlers read it with `Request::deadline()`.
- When it passes, the handler's future is dropped, queued messages are discarded and the client gets `DeadlineExceeded`.
- When the client resets the call or the connection breaks, the handler's future is dropped. Put cleanup in `Drop`.
- A client call fails with `DeadlineExceeded` at its deadline and resets the stream.

```mermaid
sequenceDiagram
  participant App
  participant Slot as Server slot
  participant Conn as Each connection
  App->>Slot: shutdown future completes
  Slot->>Slot: stop accepting
  Slot->>Conn: GOAWAY
  Conn->>Conn: calls in flight finish (or are cancelled at shutdown_grace)
  Conn->>Slot: connection ended
  Slot->>App: serve returns
```

`serve_with_shutdown` takes the shutdown future; on `Slots`, the handle's `shutdown` stops each server on every slot, in `add_server` order, then the mailboxes, and awaiting the handle waits. `Server::shutdown_grace` (or `SlotsHandle::shutdown_with_grace`) bounds the drain: past it, the handlers still running are dropped, their calls end `Cancelled`, and the connections close. A connection drained for `max_connection_age` gets at most `max_connection_age_grace` to finish its calls.

## The owner model

```mermaid
flowchart LR
  tasks["other tasks on the slot"] -->|push| q["command queue"]
  q --> drv["driver task"]
  io["I/O and timers"] --> drv
  drv -->|"events + now"| sm["sans-IO state machine"]
  sm -->|actions| drv
  drv -->|publish| snap["snapshot"]
  calls["calls"] -->|"read, no await"| snap
```

Every piece of connection, slot, channel and subchannel state has one owner. Its logic is a state machine with no I/O: events and the current time go in, actions come out, and one driver task does the waiting and carries the actions out. Other tasks reach an owner through a slot-local command queue (push never waits), and client calls read the snapshots owners publish, so hot paths never wait on an owner. Because the machines never read the clock, their tests drive every case with fake time.

| Owner | State it holds |
|---|---|
| `server/owner/connection.rs` | One server connection: handshaking, serving (keep-alive, idle and age limits), draining, closed |
| `server/owner/slot.rs` | One server slot: accepting (with backoff on accept errors), the connection registry, the shutdown |
| `client/owner/channel.rs` | One channel: resolver results, subchannels, load-balancing policy; publishes the picker snapshot |
| `client/owner/subchannel.rs` | One address: dialing with backoff, keep-alive PINGs, GOAWAY drain, extra connections |

## Crates and modules

```mermaid
flowchart TB
  build["grpc-compio-build"] -.->|"generates code for"| gc
  health["grpc-compio-health"] --> gc
  refl["grpc-compio-reflection"] --> gc
  otel["grpc-compio-otel (not published yet)"] --> gc
  subgraph gc["grpc-compio"]
    server --> transport
    server --> service
    server --> routing
    client --> transport
    server --> codec
    client --> codec
    codec --> metadata
    server --> rt
    client --> rt
  end
```

`server` holds the `Service` trait, the server builder, listeners, the connection drivers and the call engine; `transport` holds what both sides share (errors, TLS settings, I/O) and names the server and channel at tonic's paths (`transport::Server`, `transport::server::Router`, `transport::Channel`, `transport::Endpoint`); `client` holds `Channel`, `Endpoint` and balancing (it uses `transport` for TLS config and errors); `service` holds interceptors and call observers; `routing` is slot routing; `codec` frames, compresses and encodes messages; `metadata` is `MetadataMap`. `rt` is the runtime seam (compio, simulated by compio-sim in tests) and is not stable API. Health and reflection are built with `grpc-compio-build`. The API follows tonic's names, and differs where the per-slot model needs it: no `Send` bounds, native `async fn` in service traits, serving per slot, and interceptors and observers instead of tower layers.

HTTP/2 comes from `h2`, over TCP, TLS (rustls), Unix domain sockets or an in-process pipe. HTTP/3 over QUIC (gRFC G2) is the opt-in `http3` feature: `Server::http3(true)` and `Endpoint::http3(true)`. Calls work on internal stream traits, so the layers above don't know which transport carries them.

## Testing

Every test runs on compio with real sockets and on compio-sim, which simulates compio (`RUSTFLAGS="--cfg compio_sim"`, replay a seed with `COMPIO_SIM_SEED=<seed>`). See [testing](../testing/SKILL.md).
