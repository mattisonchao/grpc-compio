---
name: interceptors-and-observers
description: Wrap every call on a server or channel with a Layer (see and change metadata and messages, end calls early, time them, retry an opening), check metadata with an Interceptor, and record metrics and traces with a CallObserver and CallSpan. Use for authentication, request ids, metrics, tracing and message rewriting, in place of tower layers.
---

# Layers, interceptors and observers

grpc-compio has no tower. Its hooks, all in `grpc_compio::service`, are `!Send` and run on the call's slot:

| | `Layer` / `ClientLayer` | `Interceptor` | `CallObserver` |
|---|---|---|---|
| Sees | the whole call: metadata, each message (through a `CallHook`), response headers, the final status | metadata, extensions and deadline, no message | start, each message, end with the final status and duration |
| Can change the call | yes: metadata, messages, status; end it early; retry an opening (client) | yes: metadata, extensions, reject with a `Status` | no, it only records |
| Sync or async | async around the call; its hooks are sync | async (a plain closure works too) | sync, inline with the call |
| Where | every call of a server (`Server::layer`, `Router::layer`) or of a channel (`Channel::layer`); one service with `Layered` | one service or channel; every call with `.layer(InterceptorLayer::new(i))` | every call of a server, also refused ones |

Use a layer for anything that wraps the call. The other hooks are narrower and cheaper: an interceptor for a metadata check, an observer for metrics that must also see refused calls, a `CallFilter` (`Server::call_filter`) for refusing a call before anything is spent on it.

## Where they sit

```mermaid
flowchart LR
    c["client call"] --> ci["client Interceptor<br/>(InterceptedService)"]
    ci --> cl["ClientLayers"]
    cl --> cc["call credentials,<br/>config selector, pick"]
    cc --> chk["server: header checks"]
    chk --> cf["call filters<br/>(connection's, then server's)"]
    cf --> q["connection queue<br/>(wait or shed)"]
    q --> au["Server::authenticate<br/>(may wait)"]
    au --> rt["slot routing"]
    rt --> ls["slot load shed"]
    ls --> ob["observer on_start"]
    ob --> az["authorization policy"]
    az --> sl["server Layers"]
    sl --> si["server Interceptor<br/>(InterceptedService)"]
    si --> h["handler"]
    h --> e["CallHook on_end,<br/>CallSpan on_end"]
```

On the server:

- The call filters (`Admission::call_filter`, then `Server::call_filter`) run on the slot that accepted the connection, before the call is handed to another slot. The observer sees a call they refuse start and end, on that slot. The observer, the authorization policies, the layers and the handler run on the slot that runs the call (see [slot-routing](../slot-routing/SKILL.md)).
- `Server::authenticate` runs next on that slot, before the router and the placement, and before any of the body is read ([below](#who-sends-a-call-authenticate)).
- The observer starts before the service is looked up, so it also sees calls to an unknown service (ending `Unimplemented`), calls the authorization policy denies, and calls a layer ends early. A request the header checks reject (wrong method or content-type, bad `grpc-timeout`) is answered before the observer sees it.
- Layers run in the order added: `Server::layer` layers first, then `Router::layer` layers, then a `Layered` service's own layer. Calls the call filters, the header checks or the authorization policy refuse, and unknown methods, never reach a layer.
- Overload protection acts before the layers. A call past `concurrency_limit_per_connection` waits on its connection, before slot routing; it reaches the layers only once it runs, and one whose deadline passes while it waits never does. A shed call (the connection's queue or the slot's `LoadShed` is full) ends `RESOURCE_EXHAUSTED` right away and never reaches a layer: the observer sees it start and end, and `CallObserver::on_overload` hears `CallShed` (`CallOverMemoryBudget` when the slot holds its memory budget). So a layer can't count shed calls; an observer can.
- A rejection by a layer or an interceptor ends the call without running the handler, as a Trailers-Only response. The observer sees that status.

On the client:

- `InterceptedService` wraps the channel, so it runs first. The channel's layers run next, in the order added, then the call credentials, the config selector and the pick. Layers sit above the transport, so they cover HTTP/2 and HTTP/3 alike.

Messages and compression:

- A `CallHook` sees each message's plain serialized bytes: after decompression for messages that come in, before compression for messages that go out. Compression happens after the hooks, with the same bytes on the wire as without them.
- On the server, the observer sees request messages as they arrived, before the hooks, and response messages as sent, after the hooks. On the client, observers see request messages after the hooks (as they go to the wire), and response messages before the hooks.
- Write options don't change what hooks see. A message sent with `WriteOptions::compression()` passes the hooks as plain bytes like any other, and goes out uncompressed with the compressed flag off. A message sent `last_message(true)` passes the hooks, then ends the request (client) or the call (server), and `on_end` runs once.
- Messages a caller compressed itself (`Responses::send_compressed_message`, `ClientStream::send_compressed_message`) skip the hooks, as they skip the observer and taps.
- Hooks run in the order the layers attached them for requests (outer first), and in the opposite order for responses, response headers and the end.

## Layers

### Server: a metrics layer

[`src/lib.rs`](src/lib.rs) has `CallMetrics`, which counts calls by method and code and times them:

```rust
use grpc_compio::server::Call;
use grpc_compio::service::{CallHook, Layer, Next};
use grpc_compio::{Status, rt};

impl Layer for CallMetrics {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        call.hook(Timer {
            method: call.path().to_owned(),
            start: rt::now(),
            stats: self.stats.clone(),
        });
        next.run(call).await
    }
}

impl CallHook for Timer {
    fn on_end(&self, status: &mut Status) {
        // record status.code() and rt::now() - self.start
    }
}

let metrics = CallMetrics::default();
Server::builder().listen(addr).layer(metrics.clone()).add_service(svc).serve().await?;
```

The clock stops in `CallHook::on_end`, not after `next.run(call).await`. The deadline, a client reset and a broken connection cut the layer's future short, as they cut the handler, but `on_end` runs exactly once on every path, also when the handler panics.

What else a server layer can do with the `Call`:

- `call.headers()` and `call.headers_mut()` read and change the request metadata the handler sees. `call.extensions_mut()` passes values to the handler.
- `call.path()`, `call.call_type()` (generated services report it), `call.deadline()`, `call.remote_addr()` and `call.auth_info()` describe the call.
- Return a `Status` without calling `next.run(call)` to end the call early. The handler never runs.
- `call.hook(h)` attaches a `CallHook`:
  - `on_request(bytes)` and `on_response(bytes)` return the message the call goes on with, or an `Err(status)` that ends the call.
  - `on_response_headers(&mut metadata)` changes the response headers just before they go out.
  - `on_end(&mut status)` changes the status the client gets.

### Client: an auth layer that retries an opening

`BearerAuth` in [`src/lib.rs`](src/lib.rs) adds a token, and opens the call again when the opening fails `UNAVAILABLE`:

```rust
use grpc_compio::client::ClientStream;
use grpc_compio::service::{ClientLayer, ClientNext};
use grpc_compio::{Code, Request, Status, rt};

impl ClientLayer for BearerAuth {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let (mut metadata, extensions, ()) = request.into_parts();
        metadata.insert("authorization", self.header.clone());
        let mut attempt = 0;
        loop {
            let request = Request::from_parts(metadata.clone(), extensions.clone(), ());
            match next.run(path, request).await {
                Err(status) if status.code() == Code::Unavailable && attempt < self.retries => {
                    attempt += 1;
                    rt::sleep(self.backoff * attempt).await;
                }
                opened => return opened,
            }
        }
    }
}

let channel = Endpoint::from_static("http://[::1]:50051")
    .connect_lazy()
    .layer(BearerAuth::new("secret").retries(2));
let client = GreeterClient::new(channel); // still a GreeterClient<Channel>
```

- `Channel::layer` returns a `Channel` that shares the connections. Calls on the original channel skip the layer. `SlotAwareChannel::layer` works the same way, before the call picks a slot.
- `ClientNext` is `Copy`: run it again to open the call again.
- A client layer's future ends when the call is open, before any response, so it can only retry the opening. Calls whose messages went out are retried by the channel's retry policy (see [retries-and-service-config](../retries-and-service-config/SKILL.md)), which replays them.
- To follow the rest of the call, attach a hook to the stream `next` returns, with `stream.hook(h)`. It sees request and response messages, the response headers and the final status. `on_end` runs once, also when the caller drops the call (with `Cancelled`).

### Panics and cost

- A layer or hook that panics ends its call `Unknown` ("Unexpected error in RPC handling"), as a panicking handler does. The panic is logged, and the connection and the slot go on. With `HandlerPanics::Propagate`, a server panic resumes on the serving slot after the call is answered.
- With no layer, a call pays one branch, and each message one check of an empty list. Each layer costs one boxed future per call, and each hook one allocation per call. Nothing is allocated per message.

## Who sends a call: `authenticate`

A check that may wait (to fetch the keys of a token, say) and says who the caller is, before the call goes anywhere:

```rust
use grpc_compio::server::{Authenticate, RequestHead, Server};

#[derive(Clone, Debug)]
struct User(String);

#[derive(Clone)]
struct Tokens(Arc<Keys>);

impl Authenticate for Tokens {
    async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
        let user: User = self.0.verify(request.headers()).await?; // Err(Status::unauthenticated(..))
        request.extensions_mut().insert(user);
        Ok(())
    }
}

Server::builder().listen(addr).authenticate(tokens.clone()).add_service(svc);
// In the handler, on whichever slot it runs:
let user = request.extensions().get::<User>();
```

| Use | When |
|---|---|
| `Server::call_filter` | To turn calls away at once, from the head: a header, a quota, the peer. Sync, adds nothing, runs first. |
| `Server::authenticate` | To find out who calls. Async, adds an identity, runs before routing: a refused caller makes the server read, place and hand over nothing. |
| An interceptor | For one service, for the owner slot's state, or to change metadata. Runs last, on the slot that handles the call. |

- **An existing interceptor moves there with one line:** `.authenticate(FromInterceptor(my_interceptor))`. What it changes in the metadata still reaches the handler. An `async` closure or function is a check too.
- **It holds up only its own call,** and waits no longer than the call: the deadline, a client that gives up and the end of a shutdown's grace drop it.
- **Once per call.** The identity goes with a call to another slot and across a `ServerBridge`, and isn't checked again there. A call from a server without a check is checked by the far server, if that one has a check.
- **One per server.** A second `authenticate` is `Error::Config` when the server starts. The trait has no gRPC types but `Status`.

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
    .listen(addr)
    .add_service(GreeterServer::with_interceptor(MyGreeter::default(), auth))
    .serve()
    .await?;

// in the handler
let user = request.extensions().get::<User>().map(|u| u.0);
```

`GreeterServer::with_interceptor(inner, i)` is `InterceptedService::new(GreeterServer::new(inner), i)`; use the latter to wrap any `Service`. To check every service of a server instead, add it as a layer: `Server::builder().layer(InterceptorLayer::new(auth))`; on a channel, `channel.layer(InterceptorLayer::new(add_token))`. The interceptor runs inside the call, so the deadline and a client reset cut it short like the handler. `request.deadline()` gives the call's deadline.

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
        let _ = (call.path(), call.metadata(), call.remote_addr(), call.call_type());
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

- `CallInfo`: `path()` (`/package.Service/Method`), `metadata()` as the client sent it, `remote_addr()`, `call_type()`, and `is_client()`.
- `CallType` is `Unary`, `ClientStreaming`, `ServerStreaming` or `BidiStreaming`; `None` when the service doesn't say (generated services do).
- `CallSpan::on_message_received` (the handler took a request message) and `on_message_sent` (a response message went to the transport) are optional.
- More optional hooks: `on_message_received_bytes(size)` and `on_message_sent_bytes(size)` with the size on the wire; `on_request_message(bytes)` and `on_response_message(bytes)` with each message's plain serialized bytes; `on_request_end` (the client half-closed), `on_response_headers(metadata)` and `on_cancel` (the client reset the call). `CallInfo` also has `authority()` and `deadline()`. Loggers and metrics in [observability](../observability/SKILL.md) are built on them.
- `on_end` runs exactly once per call, after every `CallHook`, with the status the client was sent, `DeadlineExceeded` when the deadline passed, or `Cancelled` when the client reset the call or the connection broke.
- Observers add up: each `Server::observer(..)` sees every call, in the order they were added.
- `CallObserver::on_overload(OverloadEvent)` (optional) hears what [overload protection](../server/SKILL.md#overload-protection) did: `ConnectionRefused`, `CallQueued`, `CallShed` or `CallOverMemoryBudget` (a call shed, or failed while it ran, past `LoadShed::max_buffered_bytes`), each with the client's address. A shed or expired waiting call also starts and ends as usual.
- Observers are built per slot (in the `Slots::add_server` closure), so they can use `Rc` and `Cell`. Hooks run inline: record only.

### On a client

The same `CallObserver` works on a client: `channel.observer(o)` on one channel (it returns a `Channel`, sharing the connections), or `endpoint.observer(o)` on every channel made from an endpoint (`o` must be `Send + Sync` there, as the endpoint is). Observers add up, after the endpoint's.

```rust
let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy().observer(CountErrors::default());
```

- `on_start` runs when the call is made on the channel, before its layers and call credentials: `CallInfo::metadata()` is what the caller set, `call_type()` is known for generated clients, `remote_addr()` is `None` (nothing is picked yet; `on_remote_addr` tells each attempt's server), and `is_client()` is true.
- "Sent" and "received" are the client's: `on_request_message` / `on_message_sent_bytes` for each request message, `on_response_message` / `on_message_received_bytes` for each response message, `on_request_end` when the caller half-closes, `on_response_headers`, then `on_response_trailers`.
- Client-only hooks: `on_remote_addr(SocketAddr)` (the server of each attempt, retries included, when its stream opens; not told on Unix sockets or in-process), `on_optional_label(key, value)` (each optional label the attempt's pick set with `Picked::with_label`, gRFC A66: A78's `grpc.lb.locality`, A89's `grpc.lb.backend_service`, ...; by default it passes the locality on to `on_locality`), `on_attempt_end(status)` and `on_transparent_retry()` between attempts, and `on_retry_stats(RetryStats)` right before the end (gRFC A45).
- `on_end` runs once with the status the caller gets, also for a call that never reached a server (a layer refused it, no connection) and with `Cancelled` for a call the caller dropped (after `on_cancel`).
- An observer can't change the call. To change it, use a `ClientLayer` and attach a `CallHook` with `stream.hook(h)`.

## OpenTelemetry

`grpc-compio-otel` records gRFC A66's metrics with these hooks (see [observability](../observability/SKILL.md)).

```rust
use grpc_compio_otel::OtelObserver;

let provider = opentelemetry::global::meter_provider();
let server = Server::builder().observer(OtelObserver::new(&*provider));                       // grpc.server.call.*
let channel = channel.observer(OtelObserver::client(&*provider, "dns:///greeter:50051")); // grpc.client.*
```

## See also

- [errors-and-metadata](../errors-and-metadata/SKILL.md): reading and writing metadata.
- [tracing](../tracing/SKILL.md): logs, and the OpenTelemetry metrics in full.
- API: [`grpc_compio::service`](https://docs.rs/grpc-compio/latest/grpc_compio/service/).
