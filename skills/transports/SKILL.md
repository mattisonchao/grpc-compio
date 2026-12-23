---
name: transports
description: Serve and call over TCP, Unix domain sockets, the in-process transport, custom byte streams (client connectors, server incoming streams, handed-over sockets), or HTTP/3 over QUIC. Use when choosing or configuring how a grpc-compio server listens and a client dials.
---

# Transports

```mermaid
flowchart LR
    tcp["http:// or https:// Endpoint<br/>Listener::bind"] --> t1["TCP"]
    unix["unix:path Endpoint<br/>Listener::bind_unix"] --> t2["Unix domain socket"]
    inproc["Listener::in_process()"] --> t3["in-memory pipe, same slot"]
    custom["Endpoint::connector<br/>Listener::from_incoming / external"] --> t5["your byte stream"]
    h3["Endpoint .http3(true)<br/>Router::serve_http3"] --> t4["QUIC over UDP"]
    t1 --> tls{"TLS config?"}
    t2 --> tls
    t3 --> tls
    t5 --> tls
    tls --> h2["HTTP/2"]
    t4 --> h3s["HTTP/3, TLS required"]
```

Every byte-stream transport (TCP, Unix, in-process, custom) carries HTTP/2, with TLS on top when a TLS config is set ([tls](../tls/SKILL.md)). HTTP/3 runs on QUIC over UDP and always uses TLS. Calls, metadata, deadlines, cancellation, flow control and graceful shutdown behave the same on all of them.

| Transport | Server | Client endpoint | `remote_addr()` |
|---|---|---|---|
| TCP | `serve(addr)`, or `Listener::bind` | `http://host:port`, `https://...` | yes |
| Unix socket | `Listener::bind_unix(path)` | `unix:path`, `unix:///abs/path` | `None` |
| Abstract Unix socket (Linux) | `Listener::bind_unix_abstract(name)` | `unix-abstract:name` | `None` |
| vsock (Linux) | `Listener::bind_vsock(cid, port)` | `vsock:cid:port` | `None` |
| In-process | `Listener::in_process()` | returned with the listener | `None` |
| Custom stream | `Listener::from_incoming(stream)`, `Listener::external()` | any URI with `.connector(c)` | if given |
| HTTP/3 | `serve_http3(addr)` | `https://...` with `.http3(true)` | yes |

## TCP

`Router::serve(addr)` and `serve_with_shutdown(addr, signal)` bind for you. For control over the socket, bind a `Listener` yourself and call `serve_with_listener(listener, signal)`:

```rust
use grpc_compio::server::{Listener, ListenerOptions, Server};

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
- `request.peer_cred()` gives a handler the client process's credentials, a `transport::UCred` with `uid()`, `gid()` and `pid()` (as tonic's `UdsConnectInfo::peer_cred`), read with `SO_PEERCRED` (Linux, Android) or `getpeereid` (macOS, the BSDs; no pid there) when the server accepts the connection. `None` on other transports.

### Abstract sockets and vsock (Linux)

`Listener::bind_unix_abstract("my-service")` and `unix-abstract:my-service` use Linux's abstract namespace, as gRPC C++ names it: no file (the kernel's leading NUL is left out of the name), the name is free again when the listener closes, and no file permissions apply, so any process in the network namespace may connect. `Listener::bind_vsock(u32::MAX, port)` (`VMADDR_CID_ANY`) and `vsock:cid:port` talk between a virtual machine and its host (cid 2 is the host, 1 this machine through `vsock_loopback`). Both are targets too (`Channel::from_target("vsock:2:50051")`), and both fail on other platforms. compio-sim doesn't simulate either: there they fail with `Unsupported`.

## In-process

A server and its clients on the same slot, connected without sockets but still over HTTP/2:

```rust
let (listener, endpoint) = Listener::in_process();
let router = Server::builder().add_service(GreeterServer::new(MyGreeter::default()));
grpc_compio::rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();

let client = GreeterClient::new(endpoint.connect_lazy());
```

The endpoint can be configured like any other. Channels dial only from the thread that made the listener; on another thread, or once the listener is gone, calls fail with `UNAVAILABLE`.

## Custom transports

Bring your own byte stream on either side: vsock, a SOCKS or SSH tunnel, a socket from systemd socket activation, a socket another process accepted, or a test pipe. grpc-compio runs TLS (when configured) and HTTP/2 over it. Streams implement the `AsyncRead`/`AsyncWrite` traits re-exported in `grpc_compio::transport` (tokio's traits, no tokio runtime); wrap a stream with compio's own traits, such as `compio::net::TcpStream`, in `CompioIo`.

```mermaid
flowchart LR
    c["Connector::connect(DialTarget)"] --> io1["your stream"] --> ctls["TLS if tls_config"] --> ch2["HTTP/2 client"]
    inc["Stream of Accepted<br/>or ExternalAcceptor::hand_over"] --> io2["your stream"] --> stls["TLS if tls_config"] --> sh2["HTTP/2 server"]
```

**Client.** A `Connector` (or any `Fn(DialTarget) -> impl Future<Output = io::Result<Io>>`) opens each connection; the URI still names the server (its authority goes in every call, its host is the TLS server name).

```rust
use grpc_compio::client::{DialTarget, Endpoint, TcpConnector};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// A SOCKS-like tunnel: dial the relay, name the target, then speak gRPC.
let channel = Endpoint::from_static("http://backend:50051")
    .connect_with_connector_lazy(move |target: DialTarget| async move {
        let mut stream = TcpConnector::new().dial_any(&[relay]).await?;
        stream.write_all(format!("CONNECT {}:{}\n", target.host(), target.port()).as_bytes()).await?;
        stream.flush().await?; // writes are buffered until flushed
        let mut reply = [0; 3];
        stream.read_exact(&mut reply).await?;
        if &reply != b"OK\n" {
            return Err(std::io::Error::other("the relay refused"));
        }
        Ok(stream)
    });
```

- `Endpoint::connector(c)` keeps a `!Send` connector on its thread (a channel made elsewhere fails `UNAVAILABLE`); `connector_with(|| make())` makes one on each slot that dials, once per connection attempt. `connect_with_connector(_lazy)` are tonic's names.
- A connector's error fails the dial: calls get `UNAVAILABLE` with the error's message, and the channel retries after its connect backoff. The connect timeout bounds each attempt.
- `DialTarget` gives the URI, its host and port, and the addresses a balanced channel's resolver found. The endpoint's proxy and TCP options don't apply; `TcpConnector` is grpc-compio's own TCP dialing to build on.

**Server.** `Listener::from_incoming(stream)` serves any `Stream<Item = io::Result<C>>` where `C: Into<Accepted>` (`Accepted::new(io)` for any stream; grpc-compio TCP and Unix streams convert directly and keep their addresses). `Router::serve_with_incoming(_shutdown)` are the shortcuts. `Listener::external()` returns an `ExternalAcceptor` to hand over connections one at a time, as gRPC C++'s external connection acceptor; `Accepted::from_std(std::net::TcpStream)` takes a socket accepted elsewhere.

```rust
let (listener, acceptor) = Listener::external();
grpc_compio::rt::spawn(router.serve_with_listener(listener, shutdown)).detach();
acceptor.hand_over(Accepted::from_std(socket)?)?;                 // a real socket
acceptor.hand_over(Accepted::new(pipe).with_remote_addr(peer))?; // any stream
```

- Shutdown works as on any listener: no new connections (`hand_over` fails once the listener is gone), GOAWAY, calls in flight finish.
- When the incoming stream ends (or every `ExternalAcceptor` is dropped), the server takes no more connections but serves those it has, and returns once they close.
- Stream errors are accept errors: those that clear up (`ConnectionAborted`, `ConnectionReset`, `Interrupted`, `WouldBlock`, `TimedOut`) pause accepting briefly; any other ends serving with `Error::Accept`.
- Custom streams have no addresses unless you give them (`with_remote_addr`, `with_local_addr`). Local credentials serve one only with a loopback remote address.
- **Slots:** a connection is served on the slot whose listener yielded it, for its whole life. The one exception is a server with `route_by`: a TCP connection that opens with `CONNECT slot-K` is handed to slot K before TLS and HTTP/2 start, and stays there ([slot-routing](../slot-routing/SKILL.md)). `PerSlot::new(slots).serve_with(|slot| async { Ok((router, listener)) })` runs one listener of your own per slot; spreading connections across slots is up to how you feed them (calls can still move by route key with `route_by`).
- Custom streams carry HTTP/2 only. HTTP/3 runs on QUIC over UDP that grpc-compio opens itself: an endpoint with a connector and `.http3(true)` fails `UNAVAILABLE`, and never moves to HTTP/3 on an `alt-svc` advertisement.
- The built-in TCP, Unix and in-process paths are unchanged and unboxed; only custom streams go through a box.

The [`custom-transport`](src/custom.rs) example runs a server and a client over in-memory pipes: `cargo run -p skill-transports --bin custom-transport`.

## Transport security other than TLS

A handshaker secures each connection in place of TLS, where TLS would run: after dialing (and any proxy tunnel) within the connect timeout, and on servers after the connection gate within `handshake_timeout`. `ClientHandshaker` and `ServerHandshaker` (in `grpc_compio::transport`) take the new stream and return a `Handshaken`: the stream HTTP/2 runs on, plus values every request on the connection carries in its extensions. Their `AUTH_INFO` is what handlers see in `Request::auth_info` and what call credentials go by. A handshaker and TLS on one endpoint or server is `Error::Config`; HTTP/3 doesn't run over a handshaker.

ALTS, Google Cloud's transport security between workloads, is one, in the `grpc-compio-alts` crate:

```rust
use grpc_compio_alts::{AltsClient, AltsContext, AltsServer};

let alts = AltsClient::new().target_service_account("backend@my-project.iam.gserviceaccount.com");
let channel = Endpoint::from_static("http://backend.internal:50051")
    .handshaker_with(move || alts.clone())?
    .connect_lazy();

let server = Server::builder().handshaker_with(AltsServer::new)?;
// In a handler: who called.
let caller = AltsContext::from_request(&request).map(AltsContext::peer_service_account);
```

Off Google Cloud, ALTS needs a handshaker service named with `handshaker_service_address`, as in gRPC C++.

## HTTP/3 over QUIC

HTTP/3 (gRFC G2) is supported with the opt-in `http3` feature, which also turns on `tls`.

```toml
grpc-compio = { version = "0.11", features = ["http3"] }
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
- `serve_http3_with_shutdown(addr, signal)` shuts down gracefully (GOAWAY, then in-flight calls finish); `serve_http3_with_socket(socket, signal)` serves a `std::net::UdpSocket` you bound, for example one per slot with `SO_REUSEPORT`.
- **Per slot:** a `PerSlot` server with `Server::http3(true)` serves h2 and HTTP/3 on every slot, on its `listen` port (each HTTP/3 server's UDP sockets are a group of their own). On Linux its connection IDs name their slot, and a classic BPF program on the UDP sockets sends each datagram to that slot (no privileges needed), so a connection survives its client's address changing (NAT rebinding). It's on by default; `Server::http3_steering(false)` turns it off. To run your own threads, `bind_http3_per_slot(addr, slots)` gives the sockets in slot order with the program attached; serve socket `i` with `.slot(&slot_i)`. Sockets you bind yourself get no steering. The wire format is in [slot-routing/wire.md](../slot-routing/wire.md).
- **QUIC settings:** the windows (`initial_stream_window_size`, `initial_connection_window_size`), the server's `max_concurrent_streams` (QUIC's limit on bidirectional streams) and the keep-alive interval apply to QUIC as to HTTP/2. On top, `http3_idle_timeout(d)` (default 30 s; `None` never closes a quiet connection; QUIC uses the lower of both sides') and `http3_congestion_control(CongestionControl::Cubic | NewReno | Bbr)` (default CUBIC) are set on `Server` and `Endpoint` alike. The client pings every keep-alive interval, or without one every 15 s (half the idle timeout if that's shorter), so a quiet connection stays open.
- **Connection migration:** the server follows a client whose address changes (a NAT rebinding, or a move to another network) on the same connection, after QUIC validates the new path; calls in flight keep running, and later calls see the new address in `Request::remote_addr`. Steering (above) keeps a migrated connection on its slot. The client side can't migrate on purpose yet: it waits for compio-quic to be able to move an endpoint to a new socket.
- **0-RTT early data:** `Server::http3_early_data(true)` and `Endpoint::http3_early_data(true)` (both off by default) let a client that resumes a TLS session send calls before the handshake completes, saving a round trip. Early data can be replayed by an attacker, so only calls safe to repeat go early: the client sends early only calls marked `Request::set_idempotent(true)` (generated clients mark methods whose proto `idempotency_level` is `NO_SIDE_EFFECTS` or `IDEMPOTENT`), and the server runs early only methods its service reports through `Service::is_idempotent` (generated services follow the same option). Any other call waits for the handshake, which a replay never completes, so it never runs twice. An early call has no client certificates yet (`Request::peer_certs` is `None`). If the server turns the early data down (it can't resume the session), the calls sent in it are retried once after the handshake.
- HTTP/3 runs over UDP only: `.http3(true)` on a `unix:` or in-process endpoint fails `UNAVAILABLE`.
- On compio-sim, HTTP/3 runs over the simulated UDP network like the other transports, on the same std sockets as on compio.
- With [slot routing](../slot-routing/SKILL.md), HTTP/3 calls hop to their owner slot and carry the `compio-owner-slot` hint, as on HTTP/2.
- Most other gRPC implementations don't speak HTTP/3 yet; use HTTP/2 to reach them.

API: [`Connector`](https://docs.rs/grpc-compio/latest/grpc_compio/client/trait.Connector.html), [`Accepted`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.Accepted.html), [`Listener`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.Listener.html), [`Endpoint`](https://docs.rs/grpc-compio/latest/grpc_compio/client/struct.Endpoint.html).
