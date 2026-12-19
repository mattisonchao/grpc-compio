---
name: tls
description: Serve and call over TLS and mutual TLS with rustls, and read the client's certificates in a handler. Use when securing a grpc-compio server or client.
---

# TLS and mutual TLS

TLS is the opt-in `tls` cargo feature: rustls with the ring provider, TLS 1.2 and 1.3.

```toml
grpc-compio = { version = "0.2", features = ["tls"] }
```

The types live in `grpc_compio::transport`:

| Type | What it holds |
|---|---|
| `Certificate` | One or more PEM certificates: a chain, or a set of CA roots |
| `Identity` | A PEM certificate chain (leaf first) and its private key (PKCS#8, PKCS#1 or SEC1) |
| `ServerTlsConfig` | The server's identity, and optionally a client CA for mutual TLS |
| `ClientTlsConfig` | The CAs the client trusts, the server name, and optionally a client identity |
| `CertificateDer` | One DER certificate, as handlers get the client's chain |

## The handshake

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: ClientHello, ALPN h2, SNI domain_name
    S->>C: ServerHello, ALPN h2, server certificate
    Note over S: with client_ca_root, the server asks for a certificate
    C->>S: client certificate, mTLS only
    Note over C,S: either side refuses a peer that did not pick h2
    C->>S: HTTP/2 preface, then gRPC calls
```

Both sides offer only ALPN `h2` and refuse a peer that doesn't select it, as grpc-go does. HTTP/3 uses the same configs with ALPN `h3` instead (see [transports](../transports/SKILL.md)).

## Server

```rust
use grpc_compio::transport::{Certificate, Identity, Server, ServerTlsConfig};

let tls = ServerTlsConfig::new()
    .identity(Identity::from_pem(std::fs::read("server.pem")?, std::fs::read("server.key")?));

Server::builder()
    .tls_config(tls)?
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve("[::]:50051".parse()?)
    .await?;
```

- `identity` is required; `Server::tls_config` returns `Error::Tls` if it is missing or a PEM doesn't parse.
- `timeout(d)` sets how long a client has to finish the handshake. Default 10 s. A failed or slow handshake closes that connection only.
- TLS applies to every listener the server serves: TCP, Unix sockets and in-process.

## Mutual TLS

```rust
let tls = ServerTlsConfig::new()
    .identity(identity)
    .client_ca_root(Certificate::from_pem(std::fs::read("client-ca.pem")?));
```

- With `client_ca_root`, the server asks for a client certificate and verifies it against that CA. A client without one is refused.
- `.client_auth_optional(true)` also lets in clients that send no certificate; one that sends a certificate must still pass.

Handlers read the verified chain, leaf first, with `Request::peer_certs`:

```rust
async fn say_hello(&self, request: Request<HelloRequest>) -> Result<Response<HelloReply>, Status> {
    let Some(chain) = request.peer_certs() else {
        return Err(Status::unauthenticated("a client certificate is required"));
    };
    let leaf: &grpc_compio::transport::CertificateDer<'static> = &chain[0];
    // Parse `leaf` with an X.509 crate to read its subject or SANs.
    let message = format!("Hello, holder of a {}-byte certificate", leaf.len());
    Ok(Response::new(HelloReply { message }))
}
```

`peer_certs()` is `None` on plaintext connections and when the client sent no certificate. The raw `grpc_compio::server::Call` has the same `peer_certs()`. On the client, `Response::peer_certs()` (and `ClientStream::peer_certs()`) gives the chain the server presented: see the [client skill](../client/SKILL.md#which-server-answered).

## Client

```rust
use grpc_compio::client::Endpoint;
use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity};

let tls = ClientTlsConfig::new()
    .ca_certificate(Certificate::from_pem(std::fs::read("ca.pem")?))
    .domain_name("example.com")
    .identity(Identity::from_pem(client_cert, client_key)); // only for mutual TLS

let channel = Endpoint::from_static("https://example.com:50051")
    .tls_config(tls)?
    .connect()
    .await?;
let client = GreeterClient::new(channel);
```

- At least one `ca_certificate` is required: there are no built-in system roots. Call it again to trust more CAs.
- `domain_name` is checked against the server's certificate and sent as SNI. Default: the endpoint's host.
- An `https` endpoint needs `tls_config`; without one, calls fail `UNAVAILABLE`. An `http` endpoint with `tls_config` also uses TLS. With TLS the default port is 443.
- A failed handshake (untrusted CA, wrong name, no `h2`) fails calls with `UNAVAILABLE` ("authentication handshake failed").

## Testing

rustls works on bytes, so TLS also runs under the deterministic simulator (see [testing](../testing/SKILL.md)). grpc-compio's own tests generate throwaway CAs with `rcgen`; see `crates/grpc-compio/tests/transport/tls.rs`.

API: [`ServerTlsConfig`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.ServerTlsConfig.html), [`ClientTlsConfig`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.ClientTlsConfig.html).
