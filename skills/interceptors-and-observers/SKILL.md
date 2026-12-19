---
name: interceptors-and-observers
description: Check or change every call's metadata with an Interceptor (server or client side), and record metrics and traces with a CallObserver and CallSpan. Use for authentication, request ids, metrics and tracing, in place of tower layers.
---

# Interceptors and observers

grpc-compio has no tower layers. Two hooks cover what they are usually used for, both in `grpc_compio::service`:

| | `Interceptor` | `CallObserver` |
|---|---|---|
| Sees | the call's metadata, extensions and deadline, no message | start, each message, end with the final status and duration |
| Can change the call | yes: edit metadata, add extensions, reject with a `Status` | no, it only records |
| Sync or async | async (a plain closure works too) | sync, inline with the call |
| Where | per service (server), per channel (client) | per server, every call |

## Where they sit

```mermaid
flowchart LR
    c["client call"] --> ci["client Interceptor"]
    ci --> ch["Channel"]
    ch --> chk["header checks"]
    chk --> rt["core routing"]
    rt --> ob["observer on_start"]
    ob --> si["server Interceptor"]
    si --> h["handler"]
    h --> e["CallSpan on_end"]
```

On the server, the observer starts on the core that runs the call, after core routing has moved it there (see [core-routing](../core-routing/SKILL.md)), and before the service is looked up: calls to an unknown service are observed too, ending `Unimplemented`. A request rejected by the header checks (wrong method or content-type, bad `grpc-timeout`) is answered before the observer sees it. A rejection by the interceptor ends the call without running the handler; the observer sees that status.

## Interceptor

```rust
use grpc_compio::service::Interceptor;
use grpc_compio::{Request, Status};

#[derive(Clone)]
struct User(&'static str);

// A closure-style interceptor, as in tonic.
fn auth(mut req: Request<()>) -> Result<Request<()>, Status> {
    match req.metadata().get("authorization") {
        Some(token) if token == "Bearer alice" => {
            req.extensions_mut().insert(User("alice"));
            Ok(req)
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}

// An async one: `&self`, shared by the calls running at once.
struct CheckToken;
impl Interceptor for CheckToken {
    async fn call(&self, req: Request<()>) -> Result<Request<()>, Status> {
        // ... await a token lookup ...
        Ok(req)
    }
}
```

Server side: wrap one service. The handler sees the metadata and extensions the interceptor returned.

```rust
Server::builder()
    .add_service(GreeterServer::with_interceptor(MyGreeter::default(), auth))
    .serve(addr)
    .await?;

// in the handler
let user = request.extensions().get::<User>().map(|u| u.0);
```

`GreeterServer::with_interceptor(inner, i)` is `InterceptedService::new(GreeterServer::new(inner), i)`; use the latter to wrap any `Service`. The interceptor runs inside the call, so the deadline and a client reset cut it short like the handler. `request.deadline()` gives the call's deadline.

Client side: every outgoing call goes through it before it is sent; a rejection fails the call locally.

```rust
use grpc_compio::metadata::MetadataValue;

let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
let token = MetadataValue::from_static("Bearer alice");
let client = GreeterClient::with_interceptor(channel, move |mut req: Request<()>| {
    req.metadata_mut().insert("authorization", token.clone());
    Ok(req)
});
```

Interceptors are `Fn`, not `FnMut`: keep state in `Cell` or `RefCell`. No `Send` bound.

## CallObserver, CallSpan, CallInfo, CallType

```rust
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Status};

#[derive(Default)]
struct CountErrors(Rc<Cell<u64>>);
struct Span(Rc<Cell<u64>>);

impl CallObserver for CountErrors {
    type Span = Span;
    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        let _ = (call.method(), call.metadata(), call.peer(), call.call_type());
        Span(self.0.clone())
    }
}

impl CallSpan for Span {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        if status.code() != Code::Ok {
            self.0.set(self.0.get() + 1);
        }
    }
}

let server = Server::builder().observer(CountErrors::default());
```

- `CallInfo`: `method()` (`/package.Service/Method`), `metadata()` as the client sent it, `peer()`, and `call_type()`.
- `CallType` is `Unary`, `ClientStreaming`, `ServerStreaming` or `BidiStreaming`; `None` when the service doesn't say (generated services do).
- `CallSpan::on_message_received` (the handler took a request message) and `on_message_sent` (a response message went to the transport) are optional.
- More optional hooks: `on_message_received_bytes(size)` and `on_message_sent_bytes(size)` with the size on the wire; `on_request_message(bytes)` and `on_response_message(bytes)` with each message's plain serialized bytes; `on_request_end` (the client half-closed), `on_response_headers(metadata)` and `on_cancel` (the client reset the call). `CallInfo` also has `authority()` and `deadline()`. Loggers and metrics in [observability](../observability/SKILL.md) are built on them.
- `on_end` runs exactly once per call, with the status the client was sent, `DeadlineExceeded` when the deadline passed, or `Cancelled` when the client reset the call or the connection broke.
- `CallObserver::on_overload(OverloadEvent)` (optional) hears what [overload protection](../server/SKILL.md#overload-protection) did: `ConnectionRefused`, `CallQueued` or `CallShed`, each with the client's address. A shed or expired waiting call also starts and ends as usual.
- Observers are built per core (in the `serve_per_core` factory), so they can use `Rc` and `Cell`. Hooks run inline: record only.

`CallObserver` is server only. On the client, wrap the channel in your own `GrpcService` and use `ClientStream::on_end(f)` to see each call's final status, `ClientStream::on_event(f)` for message sizes and attempts, and `ClientStream::tap(t)` (a `CallTap`) for headers, messages and trailers, as `grpc-compio-otel` and `grpc-compio-logging` do.

## OpenTelemetry

`grpc-compio-otel` records gRFC A66's metrics with these hooks (see [observability](../observability/SKILL.md)).

```rust
use grpc_compio_otel::{OtelChannel, OtelObserver};

let meter = opentelemetry::global::meter("grpc-compio");
let server = Server::builder().observer(OtelObserver::new(&meter));                // grpc.server.call.*
let client = GreeterClient::new(OtelChannel::new(channel, &meter, "dns:///greeter:50051")); // grpc.client.*
```

## See also

- [errors-and-metadata](../errors-and-metadata/SKILL.md): reading and writing metadata.
- [tracing](../tracing/SKILL.md): logs, and the OpenTelemetry metrics in full.
- API: [`grpc_compio::service`](https://docs.rs/grpc-compio/latest/grpc_compio/service/).
