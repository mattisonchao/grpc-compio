---
name: interceptors-and-observers
description: Wrap every call on a server or channel with an Interceptor (see and change metadata and messages, refuse a call or end it early, time it, retry an opening), as a plain async closure or a type; say who calls with Authenticate; and record metrics and traces with a CallObserver and CallSpan. Use for authentication, request ids, metrics, tracing and message rewriting, in place of tower layers.
---

# Interceptors and observers

grpc-compio has no tower. Its hooks around calls are `!Send` and run on the call's slot. There is one for each question:

| | `Interceptor`, `ClientInterceptor` | `Authenticate` | `CallObserver` |
|---|---|---|---|
| For | anything around a call | who calls, before the server does anything for the call | metrics, tracing, logs |
| Sees | the whole call: its method, metadata, each message (through a `CallHook`), the response headers, the final status | the request's head | the start, each message, the end with the final status and duration |
| Can change the call | yes: metadata, messages, status; refuse it or end it early; retry an opening (client) | refuse it, or add to its extensions | no, it only records |
| Sync or async | async around the call; its hooks are sync | async | sync, inline with the call |
| Where | every call of a server (`Server::interceptor`, `Router::interceptor`) or a channel (`Channel::interceptor`); one service or client (`with_interceptor`) | every call of a server (`Server::authenticate`) | every call of a server or a channel, also refused ones |

`Interceptor` and `ClientInterceptor` are in `grpc_compio::service`, as are `CallHook` and `CallObserver`; `Authenticate` is in `grpc_compio::server`. (`Server::call_filter`, a sync check of the head, is hidden and unstable: xDS builds on it.)

## Where they sit

```mermaid
flowchart LR
    c["client call"] --> ci["with_interceptor<br/>(one client)"]
    ci --> co["observer on_start"]
    co --> cl["the channel's<br/>ClientInterceptors"]
    cl --> cc["call credentials,<br/>config selector, pick"]
    cc --> chk["server: header checks"]
    chk --> cf["call filters<br/>(connection's, then server's)"]
    cf --> q["connection queue<br/>(wait or shed)"]
    q --> au["Server::authenticate<br/>(may wait)"]
    au --> rt["slot routing"]
    rt --> ls["slot load shed"]
    ls --> ob["observer on_start"]
    ob --> az["authorization policy"]
    az --> sl["the server's Interceptors,<br/>then the router's"]
    sl --> si["with_interceptor<br/>(one service)"]
    si --> h["handler"]
    h --> e["CallHook on_end,<br/>CallSpan on_end"]
```

On the server:

- The call filters (hidden API, used by xDS: `Admission::call_filter`, then `Server::call_filter`) run on the slot that accepted the connection, before the call is handed to another slot. The observer sees a call they refuse start and end, on that slot. The observer, the authorization policies, the interceptors and the handler run on the slot that runs the call (see [slot-routing](../slot-routing/SKILL.md)).
- `Server::authenticate` runs next on that slot, before the router and the placement, and before any of the body is read ([below](#who-sends-a-call-authenticate)).
- The observer starts before the service is looked up, so it also sees calls to an unknown service (ending `Unimplemented`), calls the authorization policy denies, and calls an interceptor refuses. A request the header checks reject (wrong method or content-type, bad `grpc-timeout`) is answered before the observer sees it.
- Interceptors run in the order added: those of `Server::interceptor` first, then those of `Router::interceptor`, then one service's own. The first added is the outermost: it sees the call first and its status last. Calls the call filters, the header checks, `authenticate` or the authorization policy refuse, and calls to an unknown service, never reach an interceptor; a call to an unknown method of a service does, and the service ends it.
- Overload protection acts before the interceptors. A call past `concurrency_limit_per_connection` waits on its connection, before slot routing; it reaches the interceptors only once it runs, and one whose deadline passes while it waits never does. A shed call (the connection's queue or the slot's `LoadShed` is full) ends `RESOURCE_EXHAUSTED` right away and never reaches an interceptor: the observer sees it start and end, and `CallObserver::on_overload` hears `CallShed` (`CallOverMemoryBudget` when the slot holds its memory budget). So an interceptor can't count shed calls; an observer can.
- A call an interceptor refuses ends without running the handler, as a Trailers-Only response. The observer sees that status.

On the client:

- A client's own interceptor (`with_interceptor`) is around the channel, so it runs first, and a call it refuses never reaches the channel's observers. The channel's interceptors run next, in the order added, then the call credentials, the config selector and the pick. All of them sit above the transport, so they cover HTTP/2 and HTTP/3 alike.

Messages and compression:

- A `CallHook` sees each message's plain serialized bytes: after decompression for messages that come in, before compression for messages that go out. Compression happens after the hooks, with the same bytes on the wire as without them.
- On the server, the observer sees request messages as they arrived, before the hooks, and response messages as sent, after the hooks. On the client, observers see request messages after the hooks (as they go to the wire), and response messages before the hooks.
- Write options don't change what hooks see. A message sent with `WriteOptions::compression()` passes the hooks as plain bytes like any other, and goes out uncompressed with the compressed flag off. A message sent `last_message(true)` passes the hooks, then ends the request (client) or the call (server), and `on_end` runs once.
- Messages a caller compressed itself (`Responses::send_compressed_message`, `ClientStream::send_compressed_message`) skip the hooks, as they skip the observer and taps.
- Hooks run in the order the interceptors attached them for requests (outer first), and in the opposite order for responses, response headers and the end.

## Interceptors

### A check: an async closure

An async closure or function is an interceptor. It sees the call before the handler does: `Ok(())` lets it on, with what the closure changed in it, and `Err(status)` ends it without running the handler.

```rust
use grpc_compio::Status;
use grpc_compio::server::{Call, Server};

#[derive(Clone)]
struct User(&'static str);

async fn auth(call: &mut Call) -> Result<(), Status> {
    // Health checks need no token.
    if call.path().starts_with("/grpc.health.v1.Health/") {
        return Ok(());
    }
    match call.headers().get("authorization") {
        Some(token) if token == "Bearer alice" => {
            call.extensions_mut().insert(User("alice"));
            Ok(())
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}

// Every service of the server:
Server::builder().listen(addr).interceptor(auth).add_service(svc);

// In the handler:
let user = request.extensions().get::<User>().map(|user| user.0);
```

On a client, the closure gets the call's path and its request. `Ok(())` sends the call as the closure left it, and `Err(status)` fails it without sending it.

```rust
use grpc_compio::Request;
use grpc_compio::metadata::MetadataValue;

let token = MetadataValue::from_static("Bearer alice");
let channel = Endpoint::from_static("http://[::1]:50051")
    .connect_lazy()
    .interceptor(async move |_: &str, request: &mut Request<()>| {
        request.metadata_mut().insert("authorization", token.clone());
        Ok(())
    });
let client = GreeterClient::new(channel); // still a GreeterClient<Channel>
```

- Write the types of the closure's arguments (`call: &mut Call`; `_: &str, request: &mut Request<()>`): the compiler can't infer them.
- A closure is shared by the calls running at once, so it is an `AsyncFn`, not an `AsyncFnMut`: keep state in a `Cell` or `RefCell`, never borrowed across an `.await`. No `Send` bound.
- It runs inside the call: on the server, the deadline and a client reset cut it short, as they cut the handler. Around a shielded service it runs on with the handler, though the call has ended (see [server](../server/SKILL.md)).

What the `Call` tells and takes:

- `call.path()`, `call.authority()`, `call.call_type()` (generated services report it), `call.deadline()`, `call.local_addr()`, `call.remote_addr()`, `call.auth_info()`, `call.peer_certs()` (TLS) and `call.peer_cred()` (Unix sockets) describe the call.
- `call.headers()` and `call.headers_mut()` read and change the request metadata the handler sees, as an `http::HeaderMap`.
- `call.extensions()` has what ran before left for it, such as the identity [`authenticate`](#who-sends-a-call-authenticate) found, and `call.extensions_mut()` passes values to the handler.

### Around the call: a type

To run code after the handler too, implement the trait: `next.run(call)` goes on with the rest of the call and gives the status it ends with. [`src/lib.rs`](src/lib.rs) has `CallMetrics`, which counts calls by method and code and times them:

```rust
use grpc_compio::server::Call;
use grpc_compio::service::{CallHook, Interceptor, Next};
use grpc_compio::{Status, rt};

impl Interceptor for CallMetrics {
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
Server::builder().listen(addr).interceptor(metrics.clone()).add_service(svc).serve().await?;
```

The clock stops in `CallHook::on_end`, not after `next.run(call).await`. The deadline, a client reset and a broken connection cut the interceptor's future short, as they cut the handler (around a shielded service both run on), but `on_end` runs exactly once on every path, also when the handler panics.

- Return a `Status` without calling `next.run(call)` to end the call early. The handler never runs.
- `call.hook(h)` attaches a `CallHook`:
  - `on_request(bytes)` and `on_response(bytes)` return the message the call goes on with, or an `Err(status)` that ends the call.
  - `on_response_headers(&mut metadata)` changes the response headers just before they go out.
  - `on_end(&mut status)` changes the status the client gets.

### Around a client's call: an interceptor that retries an opening

`BearerAuth` in [`src/lib.rs`](src/lib.rs) adds a token, and opens the call again when the opening fails `UNAVAILABLE`:

```rust
use grpc_compio::client::ClientStream;
use grpc_compio::service::{ClientInterceptor, ClientNext};
use grpc_compio::{Code, Request, Status, rt};

impl ClientInterceptor for BearerAuth {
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
    .interceptor(BearerAuth::new("secret").retries(2));
```

- `Channel::interceptor` returns a `Channel` that shares the connections. Calls on the original channel skip the interceptor. `SlotAwareChannel::interceptor` works the same way, before the call picks a slot.
- `ClientNext` is `Copy`: run it again to open the call again.
- A client interceptor's future ends when the call is open, before any response, so it can only retry the opening. Calls whose messages went out are retried by the channel's retry policy (see [retries-and-service-config](../retries-and-service-config/SKILL.md)), which replays them.
- To follow the rest of the call, attach a hook to the stream `next` returns, with `stream.hook(h)`. It sees request and response messages, the response headers and the final status. `on_end` runs once, also when the caller drops the call (with `Cancelled`).

### One service, or one client

A generated server and client take an interceptor of their own, a type or a closure:

```rust
Server::builder()
    .listen(addr)
    .add_service(GreeterServer::with_interceptor(MyGreeter::default(), auth))
    .add_service(health) // no interceptor
    .serve()
    .await?;

let client = GreeterClient::with_interceptor(channel.clone(), BearerAuth::new("secret"));
```

- `GreeterServer::with_interceptor(inner, i)` is `InterceptedService::new(GreeterServer::new(inner), i)`; use the latter to wrap any `Service`, or a server you set options on. Around a client it wraps anything calls can be made on (`GrpcService`), not only a channel.
- The client's type names the interceptor: `GreeterClient<InterceptedService<Channel, BearerAuth>>`. A closure's type has no name, so to keep such a client in a struct, give the interceptor to the channel instead (`channel.interceptor(..)`, which stays a `Channel`) or make it a type.

### Panics and cost

- An interceptor or hook that panics ends its call `Unknown` ("Unexpected error in RPC handling"), as a panicking handler does. The panic is logged, and the connection and the slot go on. With `HandlerPanics::Propagate`, a server panic resumes on the serving slot after the call is answered.
- With no interceptor, a call pays one branch, and each message one check of an empty list. Each interceptor costs one allocation per call, the first on a channel two, and each hook one more. Nothing is allocated per message.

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
| `Server::authenticate` | To find out who calls. Async, adds an identity, runs before routing: a refused caller makes the server read, place and hand over nothing. |
| An interceptor | For one service, for the owner slot's state, or to change metadata. Runs last, on the slot that handles the call. |

- An `async` closure or function over `&mut RequestHead<'_>` is a check too.
- **It can't change the call's metadata.** What an application changes there (a header rewritten from the identity, say) goes in an interceptor, which finds the identity in `call.extensions()`.
- **It holds up only its own call,** and waits no longer than the call: the deadline, a client that gives up and the end of a shutdown's grace drop it.
- **Once per call.** The identity goes with a call to another slot and across a `ServerBridge`, and isn't checked again there. A call from a server without a check is checked by the far server, if that one has a check.
- **One per server.** A second `authenticate` is `Error::Config` when the server starts. The trait has no gRPC types but `Status`.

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

- `on_start` runs when the call is made on the channel, before its interceptors and call credentials: `CallInfo::metadata()` is what the caller set, `call_type()` is known for generated clients, `remote_addr()` is `None` (nothing is picked yet; `on_remote_addr` tells each attempt's server), and `is_client()` is true.
- "Sent" and "received" are the client's: `on_request_message` / `on_message_sent_bytes` for each request message, `on_response_message` / `on_message_received_bytes` for each response message, `on_request_end` when the caller half-closes, `on_response_headers`, then `on_response_trailers`.
- Client-only hooks: `on_remote_addr(SocketAddr)` (the server of each attempt, retries included, when its stream opens; not told on Unix sockets or in-process), `on_optional_label(key, value)` (each optional label the attempt's pick set with `Picked::with_label`, gRFC A66: A78's `grpc.lb.locality`, A89's `grpc.lb.backend_service`, ...; by default it passes the locality on to `on_locality`), `on_attempt_end(status)` and `on_transparent_retry()` between attempts, and `on_retry_stats(RetryStats)` right before the end (gRFC A45).
- `on_end` runs once with the status the caller gets, also for a call that never reached a server (an interceptor refused it, no connection) and with `Cancelled` for a call the caller dropped (after `on_cancel`).
- An observer can't change the call. To change it, use a `ClientInterceptor` and attach a `CallHook` with `stream.hook(h)`.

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
