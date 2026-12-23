---
name: compression
description: Compress gRPC messages with gzip, deflate or zstd, and how client and server negotiate it. Use when turning on message compression for a grpc-compio server or client.
---

# Compression

Each algorithm is an opt-in cargo feature named after it:

| Feature | `CompressionEncoding` variant | Wire name | Level |
|---|---|---|---|
| `gzip` | `Gzip` (RFC 1952) | `gzip` | 6 |
| `deflate` | `Deflate` (zlib format, RFC 1950) | `deflate` | 6 |
| `zstd` | `Zstd` (RFC 8878) | `zstd` | zstd's default |

```toml
grpc-compio = { version = "0.12", features = ["gzip", "zstd"] }
```

A variant of `grpc_compio::codec::CompressionEncoding` exists only when its feature is on. Without any of them, every message travels as `identity`.

## Turning it on

Compression is off unless both sides enable it. Generated servers and clients have the same two methods:

| Method | On a server | On a client |
|---|---|---|
| `accept_compressed(enc)` | Decompress requests sent in `enc` | Advertise `enc` and decompress responses in it |
| `send_compressed(enc)` | Compress responses in `enc` when the client accepts it | Compress every request in `enc` |

```rust
use grpc_compio::codec::CompressionEncoding;

// Server
let svc = GreeterServer::new(MyGreeter::default())
    .accept_compressed(CompressionEncoding::Gzip)
    .send_compressed(CompressionEncoding::Gzip);
Server::builder().listen(addr).add_service(svc).serve().await?;

// Client
let client = GreeterClient::connect("http://[::1]:50051")
    .await?
    .send_compressed(CompressionEncoding::Gzip)
    .accept_compressed(CompressionEncoding::Gzip);
```

Call `accept_compressed` / `send_compressed` more than once to enable several encodings on a server, or to accept several on a client. A client sends with one encoding: the last `send_compressed` wins. The hand-written `grpc_compio::client::Grpc` and `grpc_compio::server::Grpc` have the same methods.

## Negotiation

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: HEADERS grpc-encoding gzip, grpc-accept-encoding gzip,identity
    C->>S: request messages, compressed flag set
    Note over S: gzip not accepted means UNIMPLEMENTED plus the accepted list
    S->>C: HEADERS grpc-encoding gzip, grpc-accept-encoding gzip,identity
    S->>C: response messages, compressed flag set
    S->>C: trailers grpc-status 0
```

- The client names its request encoding in `grpc-encoding` and lists what it accepts, in the order enabled, then `identity`, in `grpc-accept-encoding`.
- The server answers with the first encoding in the client's list that it has enabled with `send_compressed`. If there is none, responses go uncompressed.
- A request in an encoding the server doesn't accept fails with `UNIMPLEMENTED`; the status metadata carries `grpc-accept-encoding` with what the server does accept (`identity` when nothing).
- The client refuses a response in an encoding it didn't accept, with `INTERNAL`, as gRPC C++ and grpc-go do.

Compression is per message: each message carries its own compressed flag, so a stream may mix compressed and plain messages.

## Per call: algorithm and level

One call can pick its own request encoding, in place of the client's `send_compressed`, as gRPC C++'s `ClientContext::set_compression_algorithm`. `None` sends it uncompressed. The server must accept the encoding.

```rust
let mut request = Request::new(HelloRequest { name });
request.set_send_compressed(CompressionEncoding::Zstd);
client.say_hello(request).await?;
```

A `CompressionLevel` (`None`, `Low`, `Medium`, `High`) works as in gRPC C++: it picks an algorithm, not how hard the algorithm works. The algorithms are ranked by how small they make a message: gzip, then deflate, then zstd. Among the usable ones, `Low` takes the lowest-ranked, `High` the highest, and `Medium` the middle one (of two, the higher one). `None`, or no usable algorithm, sends uncompressed. A level replaces `send_compressed`.

| Where | Set with | Usable algorithms |
|---|---|---|
| A client call | `Request::set_compression_level(level)` | The client's own: those it accepts plus the one it sends with (it hasn't seen the server's list yet) |
| Every response of a server | `Server::builder().default_compression_level(level)` | Those the service sends with that the client accepts |
| One response | `Response::set_compression_level(level)` (overrides the server default) | Same as above |

```rust
// zstd if the client accepts it, else deflate, else gzip
Server::builder().default_compression_level(CompressionLevel::High)

// in a handler: the lightest one the client takes
let mut reply = Response::new(reply);
reply.set_compression_level(CompressionLevel::Low);
```

On a request, `set_send_compressed` and `set_compression_level` replace each other; the last one set wins. Server levels apply to services built on `server::Grpc`, which includes generated ones.

## Limits and errors

| Case | Status |
|---|---|
| Decompressed message larger than `max_decoding_message_size` (default 4 MiB) | `RESOURCE_EXHAUSTED`, checked while inflating, so a small "bomb" can't allocate the full size |
| Corrupt compressed data | `INTERNAL` |
| Compressed flag set but no `grpc-encoding` | `INTERNAL` |

## Sending one message plain

A handler can skip compression for its single reply (unary and client-streaming methods):

```rust
let mut reply = Response::new(HelloReply { message });
reply.disable_compression();
Ok(reply)
```

In a stream, each message can go plain on its own, as gRPC C++'s `WriteOptions::set_no_compression`: send it as `Outgoing::new(message, options)`, an item that pairs the message with its `WriteOptions`. It works in request streams on a client and response streams on a server, generated code and boxed streams included; see the `streaming` skill.

```rust
use grpc_compio::codec::{Outgoing, WriteOptions};

let plain = WriteOptions::new().compression(false);
let replies = futures_util::stream::iter([
    Ok(Outgoing::new(already_compressed_blob, plain)),
    Ok(Outgoing::from(summary)),
]);
Ok(Response::new(replies))
```

The message goes out with its compressed flag off; the call's `grpc-encoding` stays, which gRPC allows. Other messages follow the client's or server's setting.

API: [`CompressionEncoding`](https://docs.rs/grpc-compio/latest/grpc_compio/codec/enum.CompressionEncoding.html).
