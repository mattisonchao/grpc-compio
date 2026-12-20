---
name: errors-and-metadata
description: Return and read gRPC errors (Status, Code, messages, binary error details) and send or read metadata in headers and trailers, ASCII and binary. Use when a handler must fail with a specific code, or a call must carry extra name/value data.
---

# Errors and metadata

## Status and Code

A handler fails by returning `Err(Status)`; a client gets `Err(Status)` back. `Status` is `Send + Sync` and cheap to move (boxed).

```rust
use grpc_compio::{Code, Status};

return Err(Status::not_found(format!("no user {id}")));       // one constructor per code
return Err(Status::new(Code::FailedPrecondition, "locked"));  // or by code

match client.get_user(req).await {
    Ok(resp) => { /* ... */ }
    Err(status) if status.code() == Code::NotFound => { /* ... */ }
    Err(status) => eprintln!("{}: {}", status.code(), status.message()),
}
```

- Codes are the 17 gRPC codes, `Code::Ok` to `Code::Unauthenticated`. A `grpc-status` the client can't parse becomes `Unknown`.
- `message()` travels percent-encoded in `grpc-message` and is decoded on receipt.
- `Status::from_error(err)` turns any boxed error into a status: a `Status`, an `h2::Error`, a timeout or connect error in the source chain map to their codes, anything else is `Unknown`.
- `status.set_source(Arc::new(err))` keeps the cause for `Error::source`, locally only.

## Rich error details

The companion crate `grpc-compio-types` (as tonic-types) has the standard `google.rpc` error details (`BadRequest`, `RetryInfo`, `ErrorInfo`, `QuotaFailure`, `PreconditionFailure`, `DebugInfo`, `RequestInfo`, `ResourceInfo`, `Help`, `LocalizedMessage`). They travel as an encoded `google.rpc.Status` in `grpc-status-details-bin`, so gRPC C++, grpc-go, grpc-java and tonic read them too.

```rust
use grpc_compio_types::{ErrorDetails, StatusExt};

// server side
let mut details = ErrorDetails::with_bad_request_violation("email", "not an address");
details.set_retry_info(Duration::from_secs(1));
return Err(Status::with_error_details(Code::InvalidArgument, "bad email", details));

// client side
let details = status.check_error_details()?; // Err only for details that don't decode
if let Some(bad) = details.bad_request() { /* bad.field_violations */ }
let retry = status.retry_info();             // one type, skipping what doesn't decode
```

- Writers keep tonic's names: `with_error_details`, `with_error_details_and_metadata`, `with_error_details_vec`, `with_error_details_vec_and_metadata`. The `_vec` forms take a list of `ErrorDetail` and keep its order.
- Readers drop tonic's `get_` (each has it as a doc alias): `check_error_details`/`error_details`, `check_error_details_vec`/`error_details_vec`, and one per type (`retry_info()`, `bad_request()`, ...). The `check_` ones fail with `DetailsError`; the others skip what doesn't decode. No details read as empty, not as an error.
- A detail of another type comes back as `ErrorDetail::Unknown(prost_types::Any)`. `RpcStatusExt` has the same readers on a decoded `pb::Status`.
- As in gRPC C++, the encoded `google.rpc.Status` carries the status's own code and message.

Without the crate, `Status::with_details(code, message, details: Bytes)` sends any bytes base64-encoded in `grpc-status-details-bin`, and `status.details()` reads them.

`with_metadata(code, message, metadata)` and `with_details_and_metadata(..)` add custom trailers to an error; `status.metadata()` reads them on the client.

## MetadataMap

Metadata is name/value pairs in HTTP/2 headers and trailers. Names are lowercase. Names ending in `-bin` hold binary values (base64 on the wire, padded or not); all others hold printable ASCII. The two kinds have separate methods, so they can't be mixed up.

| Text | Binary | |
|---|---|---|
| `insert("x-user", "alice".parse()?)` | `insert_bin("trace-bin", MetadataValue::from_bytes(&[0, 255]))` | set one value |
| `append(..)` | `append_bin(..)` | add another value |
| `get("x-user")?.to_str()?` | `get_bin("trace-bin")?.to_bytes()?` | read the first value |
| `get_all("x-user")` | `get_all_bin("trace-bin")` | read every value |
| `remove(..)` | `remove_bin(..)` | |

`insert("name-bin", ..)` with a text value panics (and the reverse). `MetadataValue::from_static("v")` builds a constant. `te`, `content-type`, `grpc-status`, `grpc-message` and `grpc-message-type` are reserved: they are dropped from what you send.

## Request and response metadata

```rust
// Client: request headers.
let mut req = Request::new(GetUser { id: 42 });
req.metadata_mut().insert("x-request-id", "r-17".parse()?);

// Server: read them, set response headers and trailers.
async fn get_user(&self, req: Request<GetUser>) -> Result<Response<User>, Status> {
    let rid = req.metadata().get("x-request-id").cloned();
    let mut resp = Response::new(self.load(req.get_ref().id)?);
    if let Some(rid) = rid { resp.metadata_mut().insert("x-request-id", rid); }
    resp.trailers_mut().insert("x-cost", "3".parse()?);
    Ok(resp)
}
```

On the client:

- Unary and client-streaming: `resp.metadata()` has the headers with the trailers merged in, `resp.trailers()` the trailers alone (without `grpc-status` and `grpc-message`).
- Server-streaming and bidi: `resp.metadata()` has the headers; the trailers come from `stream.trailers().await` after the last message.
- On an error, the trailers sent with it are in `status.metadata()`.

Trailers are sent only when the call ends `Ok`. If it fails, the error's own metadata goes out instead and the response's trailers are dropped. A stream that learns its trailers at the end can finish with `Err(Status::with_metadata(Code::Ok, "", trailers))`: the call ends `Ok` and those entries join the trailers.

## Where it travels

```mermaid
sequenceDiagram
    participant S as Server
    participant C as Client
    alt the call sent a message or a response stream
        S->>C: HEADERS with response metadata
        S->>C: DATA with messages
        S->>C: TRAILERS with grpc-status, grpc-message, details, trailers
    else Trailers-Only, it ended before any message
        S->>C: one HEADERS block with metadata and grpc-status, end of stream
    end
```

Trailers-Only happens when a unary or client-streaming handler returns `Err`, the interceptor rejects the call, the method is unknown, or the call fails before a response. A streaming handler that returns `Ok` sends its headers at once, so its status always comes in trailers.

## See also

- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): check or add metadata on every call.
- [streaming](../streaming/SKILL.md): trailers on streams.
- API: [`grpc_compio::Status`](https://docs.rs/grpc-compio/latest/grpc_compio/struct.Status.html), [`grpc_compio::metadata`](https://docs.rs/grpc-compio/latest/grpc_compio/metadata/).
