---
name: transports
description: Serve and call over TCP, Unix domain sockets, the in-process transport, or HTTP/3 over QUIC. Use when choosing or configuring how a grpc-compio server listens and a client dials.
---

# Transports

```mermaid
flowchart LR
    tcp["http:// or https:// Endpoint<br/>Listener::bind"] --> t1["TCP"]
    unix["unix:path Endpoint<br/>Listener::bind_unix"] --> t2["Unix domain socket"]
    inproc["Listener::in_process()"] --> t3["in-memory pipe, same core"]
    h3["Endpoint .http3(true)<br/>Router::serve_http3"] --> t4["QUIC over UDP"]
    t1 --> tls{"TLS config?"}
    t2 --> tls
    t3 --> tls
    tls --> h2["HTTP/2"]
    t4 --> h3s["HTTP/3, TLS required"]
```

Every byte-stream transport (TCP, Unix, in-process) carries HTTP/2, with TLS on top when a TLS config is set ([tls](../tls/SKILL.md)). HTTP/3 runs on QUIC over UDP and always uses TLS. Calls, metadata, deadlines, cancellation, flow control and graceful shutdown behave the same on all of them.

| Transport | Server | Client endpoint | `remote_addr()` |
|---|---|---|---|
| TCP | `serve(addr)`, or `Listener::bind` | `http://host:port`, `https://...` | yes |
| Unix socket | `Listener::bind_unix(path)` | `unix:path`, `unix:///abs/path` | `None` |
| In-process | `Listener::in_process()` | returned with the listener | `None` |
| HTTP/3 | `serve_http3(addr)` | `https://...` with `.http3(true)` | yes |

## TCP

`Router::serve(addr)` and `serve_with_shutdown(addr, signal)` bind for you. For control over the socket, bind a `Listener` yourself and call `serve_with_listener(listener, signal)`:

```rust
use grpc_compio::transport::{Listener, ListenerOptions, Server};

let listener = Listener::bind(addr, ListenerOptions::new().reuse_port(true)).await?;
Server::builder()
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve_with_listener(listener, std::future::pending())
    .await?;
```

`ListenerOptions::configure(f)` runs `f` on the socket before bind (for `SO_INCOMING_CPU` or a reuseport BPF program), and `Listener::from_std` wraps a `std::net::TcpListener` you built.

## Unix domain sockets

```rust
let listener = Listener::bind_unix("/run/greeter.sock").await?;
// ...serve_with_listener(listener, signal)

let client = GreeterClient::connect("unix:/run/greeter.sock").await?;
```

- `unix:path` takes a relative or absolute path; `unix://` must be followed by an absolute path (`unix:///run/greeter.sock`). Calls carry `http://localhost` as their URI.
- A stale socket file left by a dead server is replaced. A socket a live server listens on, or a file that isn't a socket, fails with `AddrInUse`.
- The file is removed when the listener is dropped. Unix only; elsewhere the endpoint is an error.

## In-process

A server and its clients on the same core, connected without sockets but still over HTTP/2:

```rust
let (listener, endpoint) = Listener::in_process();
let router = Server::builder().add_service(GreeterServer::new(MyGreeter::default()));
grpc_compio::rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();

let client = GreeterClient::new(endpoint.connect_lazy());
```

The endpoint can be configured like any other. Channels dial only from the thread that made the listener; on another thread, or once the listener is gone, calls fail with `UNAVAILABLE`.

## HTTP/3 over QUIC

HTTP/3 (gRFC G2) is supported with the opt-in `http3` feature, which also turns on `tls`.

```toml
grpc-compio = { version = "0.6", features = ["http3"] }
```

```rust
// Server: needs the server's TLS config; ALPN becomes h3.
Server::builder()
    .tls_config(ServerTlsConfig::new().identity(identity))?
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve_http3("[::]:50051".parse()?)
    .await?;

// Client
let channel = Endpoint::from_static("https://example.com:50051")
    .tls_config(ClientTlsConfig::new().ca_certificate(ca))?
    .http3(true)
    .connect()
    .await?;
```

- TLS is required on both sides: a server without `tls_config` fails with `Error::Tls`, a client without one fails calls `UNAVAILABLE`. The server must select ALPN `h3`.
- `serve_http3_with_shutdown(addr, signal)` shuts down gracefully (GOAWAY, then in-flight calls finish); `serve_http3_with_socket(socket, signal)` serves a `std::net::UdpSocket` you bound, for example one per core with `SO_REUSEPORT`.
- The endpoint's window sizes apply to QUIC. QUIC pings keep the connection alive every keep-alive interval, or every 15 s without one, since QUIC closes a connection quiet for 30 s.
- HTTP/3 runs over UDP only: `.http3(true)` on a `unix:` or in-process endpoint fails `UNAVAILABLE`.
- Not under the deterministic simulator: there, calls on an HTTP/3 endpoint fail `UNAVAILABLE`.
- Most other gRPC implementations don't speak HTTP/3 yet; use HTTP/2 to reach them.

API: [`Listener`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.Listener.html), [`Endpoint`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.Endpoint.html).
