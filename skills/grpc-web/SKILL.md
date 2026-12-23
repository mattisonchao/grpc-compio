---
name: grpc-web
description: Serve browser clients with grpc-web (grpc-compio-web) over HTTP/1.1 or HTTP/2, with CORS. Use when a web page must call a grpc-compio server directly, without an Envoy proxy.
---

# grpc-web

Browsers can't speak gRPC: they don't expose HTTP/2 trailers and mostly
send HTTP/1.1. grpc-web ([PROTOCOL-WEB]) moves the trailers into the
response body. `grpc-compio-web` translates grpc-web on the server, so a
grpc-web client (grpc-web JS, or Connect's grpc-web transport) calls your
services unchanged.

```toml
[dependencies]
grpc-compio = "0.12"
grpc-compio-web = "0.12"
```

```rust,ignore
use grpc_compio::server::Server;
use grpc_compio_web::{Cors, GrpcWebLayer};

Server::builder()
    .listen("[::]:8080".parse()?)
    // Browsers send grpc-web over HTTP/1.1; HTTP/2 clients keep working.
    .accept_http1(true)
    .http_adapter(
        GrpcWebLayer::new().cors(
            Cors::new()
                .allow_origins(["https://app.example.com"])
                .allow_headers([http::header::AUTHORIZATION]),
        ),
    )
    .add_service(GreeterServer::new(MyGreeter))
    .serve()
    .await?;
```

```mermaid
flowchart LR
    B[Browser] -- "grpc-web(-text), HTTP/1.1 or HTTP/2" --> A[GrpcWebLayer]
    A -- "gRPC call" --> S[Your service]
    G[gRPC client] -- "gRPC, HTTP/2" --> S
```

## What it does

- **Content types:** `application/grpc-web` and `application/grpc-web-text`,
  with or without `+proto`. The response uses the request's type.
  `-text` bodies are base64, and the request may come as several padded
  pieces.
- **Calls:** unary and server streaming. Browsers can't stream requests.
- **Status:** in a trailers frame at the end of the body. A call that fails
  before any message (Trailers-Only) keeps `grpc-status` in the headers.
- **CORS:** on by default, and any origin may call (`Cors::new()`). Use
  `allow_origins` and `allow_headers` to narrow it. A preflight gets 204,
  and an origin that isn't allowed gets 403. `GrpcWebLayer::new().cors(None)`
  turns CORS off, for same-origin pages or a proxy in front.

## HTTP/1.1 on the server

`Server::accept_http1(true)` (the `http1` feature, which `grpc-compio-web`
turns on by default) lets connections speak HTTP/1.1. With TLS, ALPN
offers `http/1.1` after `h2`. Without TLS, the server tells HTTP/1.1 from
HTTP/2 by the first bytes. HTTP/1.1 carries only
requests an `HttpAdapter` translates. Plain gRPC over HTTP/1.1 gets
`505 HTTP Version Not Supported`. Each connection serves one request at a
time and keeps the connection open between requests. Calls run on the slot
that accepted the connection, even with `route_by`.

## Your own adapter

`GrpcWebLayer` is an `HttpAdapter`, a public hook in `grpc_compio::server`.
`adapt` sees each request head first and returns one of:
- `Adapt::Pass`: serve the request as it is;
- `Adapt::Respond(response)`: answer it without a call;
- `Adapt::Translate(translator)`: turn it into a call, with a `BodyTranslator`
  for its bodies.

[PROTOCOL-WEB]: https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md
