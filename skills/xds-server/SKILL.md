---
name: xds-server
description: Serve gRPC with configuration from an xDS management server (gRFC A36): the listener of the serving address, filter chains, per-chain TLS (A29), RBAC (A41), serving status and draining. Use when building or debugging an xDS-enabled grpc-compio server.
---

# xDS-enabled servers

An `XdsServer` serves your services the way the management server's listener for its address says. With no such listener, it serves nothing.

```rust
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio_xds::server::XdsServer;

let xds = XdsServer::new(client)            // an XdsClient on this core
    .xds_credentials(true)                  // take TLS from the filter chains
    .on_serving_status(|name, status| println!("{name}: {status:?}"));
let mut server = xds.configure(Server::builder()); // your fallback TLS, limits...
let router = server.add_service(my_service);
let listener = Listener::bind("0.0.0.0:50051".parse()?, ListenerOptions::new()).await?;
xds.serve_with_listener(router, listener, shutdown_signal).await?;
```

## The listener

The listener resource is named by the bootstrap's `server_listener_resource_name_template`, with `%s` replaced by the listening address: `0.0.0.0:50051` or `[::]:50051`. Without a template, `serve_with_listener` fails.

```mermaid
flowchart LR
    B[bootstrap template<br/>grpc/server?addr=%s] -->|"%s = 0.0.0.0:50051"| N[listener name]
    N -->|LDS watch| L[Listener]
    L -->|RDS names| R[RouteConfigurations]
    L --> S[serve]
    R --> S
```

A listener is rejected (NACKed) when it has `listener_filters`, `use_original_dst`, overlapping filter chain matches, or a chain the server can't run: anything but exactly one `HttpConnectionManager`, unknown non-optional HTTP filters, or the router not last.

## Serving status

```mermaid
stateDiagram-v2
    [*] --> NotServing
    NotServing --> Waiting: listener for this address
    Waiting --> Serving: every RDS it names answered
    Serving --> Serving: new listener (old connections drain)
    Serving --> NotServing: listener removed, or for another address
    Waiting --> NotServing: listener removed
```

- **Not serving:** new connections are closed at once, before any TLS or HTTP/2 bytes. Open connections drain.
- **A rejected update** keeps the listener in use. With none in use, the server stays not serving and reports why.
- **Changes** go to `on_serving_status`, or to the log at info and warn level.

## A connection: the filter chain

Each new connection gets the filter chain whose `FilterChainMatch` is most specific for its addresses, or the default chain. Without either, it is closed.

```mermaid
flowchart TD
    C[new connection<br/>local and remote address] --> D{destination prefix}
    D -->|longest match| T{source type}
    T -->|loopback or same IP / external| SP{source prefix}
    SP -->|longest match| P{source port}
    P --> CH[chain]
    D -.no chain matches.-> DF[default chain or close]
```

- **Levels:** checked in Envoy's order, keeping at each level only the most specific matching chains; an unset criterion is the least specific.
- **Never matching:** `destination_port`, `server_names`, `application_protocols`, and transport protocols other than `raw_buffer`. A server can't see them before the handshake.

## A call: routes and RBAC

```mermaid
flowchart LR
    A[call] --> VH{virtual host<br/>by :authority}
    VH -->|none| U1[UNAVAILABLE]
    VH --> RT{first matching route}
    RT -->|none| U2[UNAVAILABLE]
    RT -->|not non_forwarding_action| U3[UNAVAILABLE]
    RT --> RB[RBAC filters in order<br/>route, then vhost override]
    RB -->|denied| PD[PERMISSION_DENIED]
    RB -->|allowed| H[your handler]
```

- **Routes:** inline routes, or RDS. RDS updates apply to open connections at once. Routes that never arrive fail calls with `UNAVAILABLE` while the server keeps serving.
- **RBAC actions (gRFC A41):** `ALLOW` takes what a policy matches, `DENY` refuses it and takes the rest, and `LOG` or no rules takes everything. `RBACPerRoute` overrides apply per route or virtual host.
- **RBAC data a server lacks:** `metadata` never matches, and the requested server name is empty.
- **Principals:** they match the client certificate's URI SANs, DNS SANs and subject, over TLS only.

## TLS: xDS credentials (gRFC A29)

With `xds_credentials(true)`, a chain's `DownstreamTlsContext` secures its connections. The certificate comes from the bootstrap's `file_watcher` certificate providers, which pick up rotated files. A client CA is optional, and so is a required client certificate. Chains without TLS, or every chain when `xds_credentials` is off, use the server's own TLS config or plaintext: the fallback.

```mermaid
flowchart LR
    CH[chain] -->|DownstreamTlsContext| P[certificate providers<br/>file_watcher]
    P --> TLS[TLS per connection]
    CH -->|no transport_socket| FB[fallback: server's TLS or plaintext]
```

## Draining

A new listener drains the connections of the old one: GOAWAY, then calls in flight get the drain grace (`drain_grace`, 10 minutes by default) before the connection closes. The listening socket stays open throughout, and new connections get the new listener.

```mermaid
sequenceDiagram
    participant M as management server
    participant S as XdsServer
    participant O as old connection
    participant N as new connection
    M->>S: Listener v2
    S->>O: GOAWAY
    O-->>S: calls in flight finish (within the grace)
    N->>S: connect
    S-->>N: served with v2
```

## Testing your server

`grpc-compio-xds`'s own tests run the server against a fake management server on both runtimes (compio and the deterministic simulator). They are a good template: set the listener in the fake server's store, wait for `ServingStatus::Serving`, then make calls.
