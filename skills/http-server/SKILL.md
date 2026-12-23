---
name: http-server
description: Serve plain HTTP/1.1 beside gRPC with HttpServer: services at paths (exact or prefix), request and response bodies (HttpBody), the shared authenticate check, limits, TLS, shutdown, and running it on a slot next to a gRPC server. Use for /metrics, health or status pages, and small admin endpoints.
---

# HTTP server

`HttpServer` serves plain HTTP/1.1 on a port of its own: a few services at
paths, such as `/metrics` or a status page. It accepts connections the way
`Server` does (the same builder names and defaults, TLS, limits, shutdown),
and a slot runs it beside its gRPC servers. It needs the `http1` feature,
the HTTP/1 stack grpc-web's `accept_http1` uses too.

```toml
grpc-compio = { version = "0.12", features = ["http1"] }
```

It is not a web framework. It has no path parameters, middleware,
extractors, JSON, cookies, static files, compression or WebSocket.

## Services at paths

```rust
use grpc_compio::server::{HttpBody, HttpServer, HttpService};
use http::{Method, Request, Response, StatusCode};

struct Status;

impl HttpService for Status {
    async fn call(&self, request: Request<HttpBody>) -> Response<HttpBody> {
        if request.method() != Method::GET && request.method() != Method::HEAD {
            let mut answer = Response::new(HttpBody::empty());
            *answer.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
            return answer;
        }
        Response::new(HttpBody::from("serving\n"))
    }
}

HttpServer::builder()
    .listen("[::]:8080".parse()?)
    .add_service("/status", Status)
    .add_service("/healthz", async |_: Request<HttpBody>| Response::new(HttpBody::from("ok\n")))
    .serve()
    .await?;
```

- **The path is fixed when the service is added.** `"/status"` takes that path
  alone (any query string goes with it). `"/shards/"` takes everything below
  it. The longest match wins, and a request that matches nothing gets `404`.
- **The service decides on methods.** It answers `405` itself for a method it
  doesn't take. For `HEAD`, hyper sends the head of its answer with the
  body's length and no body.
- **A service answers its own errors.** `call` returns a response, never an
  error. A service that panics is answered `500`, under the rule `Server` has
  for handlers (`handler_panics`).
- **What the connection knows of the client** is read with `HttpRequestExt`:
  `request.remote_addr()`, `local_addr()`, `auth_info()` and, with `tls`,
  `peer_certs()`, as a gRPC `Request` has them.
- `HttpService` is not `Send`. Its future runs on the slot that accepted the
  connection, and it can keep `Rc` state. Async closures implement it.
- A path without a leading `/`, the same path twice, or `authenticate` set
  twice is `Error::Config` before any port opens.

## Bodies

`HttpBody` serves both directions.

- **Responses** are made from `Bytes`, `String`, `&'static str` or `Vec<u8>`,
  or are `HttpBody::empty()`.
- **Requests** are read piece by piece with `data().await`, or whole with
  `collect(limit).await`. `collect` fails with `HttpBodyError::TooLarge` past
  the limit, at once when the client said a larger `content-length`.
  `size_hint()` gives what is left to read, when it is known.

```rust
async fn echo(request: Request<HttpBody>) -> Response<HttpBody> {
    match request.into_body().collect(64 * 1024).await {
        Ok(body) => Response::new(HttpBody::from(body)),
        Err(_) => {
            let mut answer = Response::new(HttpBody::empty());
            *answer.status_mut() = StatusCode::PAYLOAD_TOO_LARGE;
            answer
        }
    }
}
```

The server reads past a body the service doesn't read, up to 1 MiB, so the
connection can serve its next request. Past that, or once the rest stops
coming for the `handshake_timeout`, the connection closes after the
response.

## On a slot, beside gRPC

A slot takes an `HttpServer` from `add_server` as it takes a `Router`. Its
port opens with the others, it stops in its `add_server` turn, and
`local_addrs()` lists it. A service can keep the slot's mailbox and ask it:

```rust
let control = Slot::new("control")
    .mailbox(|_slot| Shards::default())
    .add_server(move |_slot| Server::builder().listen(grpc_addr).add_service(control_service()))
    .add_server(move |slot| {
        let shards = slot.mailbox(slot.id());
        HttpServer::builder()
            .listen(http_addr)
            .add_service("/shards", ShardsPage { shards })
    })
    .serve();
```

On `Slots`, every slot serves the HTTP port (with `SO_REUSEPORT`), as it
does a gRPC one.

## Authentication

`authenticate` takes the same value as `Server::authenticate`, so one check
guards both servers of a slot. It runs before the path is looked up, so a
caller it refuses doesn't learn which paths exist. What it adds to the
request's extensions (an identity, say) is there for the service.

```rust
let check = Tokens::new(keys); // impl Authenticate + Clone
let control = Slot::new("control")
    .add_server({
        let check = check.clone();
        move |_slot| Server::builder().listen(grpc_addr).authenticate(check.clone()).add_service(control_service())
    })
    .add_server(move |_slot| {
        HttpServer::builder()
            .listen(http_addr)
            .authenticate(check.clone())
            .add_service("/shards", shards_page())
    })
    .serve();
```

A refusal is answered as follows:

| The check's status | HTTP answer |
|---|---|
| `Unauthenticated` | `401`, with `WWW-Authenticate` from the status's `www-authenticate` metadata entry, else `Bearer` |
| `PermissionDenied` | `403` |
| `Unavailable` | `503` |
| anything else | `500` |

A `connection_gate`'s per-connection call filter (both hidden and unstable, for xDS) checks each request head
before `authenticate`, and its refusals are answered the same way.

## Settings

They have `Server`'s names and defaults:

| Setting | Default | |
|---|---|---|
| `listen(addr)`, `listener(listener)` | none | one of them is needed |
| `tls_config(config)` | off | ALPN offers `http/1.1` alone |
| `max_connections(n)` | no limit | per slot; past it a connection is closed when accepted |
| `handshake_timeout(d)` | 120 s | the wait for the first request head, and the idle limit between requests |
| `max_header_size(bytes)` | 16 KiB | a bigger head, or one with more than 128 fields, gets `431` |
| `shutdown_grace(d)` | none | past it, a service still answering is dropped and its connection closed |
| `tcp_nodelay`, `tcp_keepalive`, `tcp_keepalive_interval`, `tcp_keepalive_retries` | as `Server` | |
| `connection_gate(gate)` | none | hidden, unstable (xDS): refuses connections, picks their TLS, and filters their requests |
| `handler_panics(mode)` | `Answer` | `Propagate` resumes the panic on the serving slot after the `500` |

Connections are HTTP/1.1, one request at a time, kept alive between
requests. A client that goes away drops the service's future.

## Serving `/metrics`

`HttpServer` knows nothing of metrics. A `/metrics` endpoint is a short
service of your own that encodes the Prometheus registry. The official
`opentelemetry-prometheus` exporter and grpc-compio-otel's
`HistogramCollector` fill that registry (see
[observability](../observability/SKILL.md#exporting-to-prometheus)). Here the
data slots serve gRPC, and a control slot serves `/metrics`:

```rust
use grpc_compio::server::{HttpBody, HttpServer, HttpService, Server, Slot, Slots};
use grpc_compio_otel::{HistogramCollector, OtelObserver, OtelSlots};
use http::header::CONTENT_TYPE;
use http::{Request, Response, StatusCode};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use prometheus::{Registry, TextEncoder};

struct Metrics {
    registry: Registry,
}

impl HttpService for Metrics {
    async fn call(&self, _request: Request<HttpBody>) -> Response<HttpBody> {
        match TextEncoder::new().encode_to_string(&self.registry.gather()) {
            Ok(text) => Response::builder()
                .header(CONTENT_TYPE, "text/plain; version=0.0.4")
                .body(HttpBody::from(text))
                .expect("a valid response"),
            Err(_) => {
                let mut failed = Response::new(HttpBody::empty());
                *failed.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                failed
            }
        }
    }
}

let registry = Registry::new();
let exporter = opentelemetry_prometheus::exporter().with_registry(registry.clone()).build()?;
let provider = SdkMeterProvider::builder().with_reader(exporter).build();
registry.register(Box::new(HistogramCollector::default()))?; // feature `prometheus`, patched SDK

let data = Slots::new("data", 4)
    .observer(OtelSlots::new(&provider))
    .add_server({
        let provider = provider.clone();
        move |_slot| {
            Server::builder()
                .listen(grpc_addr)
                .observer(OtelObserver::new(&provider))
                .add_service(GreeterServer::new(MyGreeter))
        }
    })
    .serve();

let control = Slot::new("control")
    .add_server(move |_slot| {
        HttpServer::builder()
            .listen(http_addr)
            .add_service("/metrics", Metrics { registry: registry.clone() })
    })
    .serve();
```

- **Keep `provider` alive** while you serve, as `main` does here. Dropping its
  last handle shuts it down, and the SDK's series (counters, gauges) leave
  the registry. nanometer's histograms stay, since the collector reads them
  directly.
- `HistogramCollector` needs the patched OpenTelemetry SDK. This example runs
  as a test in that workspace:
  [`tests/otel-histograms/tests/metrics_endpoint.rs`](../../tests/otel-histograms/tests/metrics_endpoint.rs).
  It scrapes the counters, the histograms with their buckets, and the
  per-slot gauges.
- Listen on loopback or a private address, or guard the server with
  `authenticate`.

## Shutdown

`serve_with_shutdown(signal)`, or the slot's shutdown, stops accepting and
answers no new request. A request in flight finishes and its response says
`connection: close`. An idle connection closes at once. Past the
`shutdown_grace`, the services still answering are dropped.

## See also

- [server](../server/SKILL.md): the gRPC server whose settings these follow,
  and slots.
- [grpc-web](../grpc-web/SKILL.md): HTTP/1.1 for gRPC itself, with
  `Server::accept_http1`.
