---
name: health-and-reflection
description: Serve grpc.health.v1 (Check, Watch, List) from any slot, have balanced clients skip unhealthy servers (client-side health checks, gRFC A17), and serve reflection (v1 and v1alpha) for grpcurl and grpc_cli. Use when a load balancer, Kubernetes, another gRPC client or a debugging tool needs to know a server's health or services.
---

# Health and reflection

Two companion crates serve the standard gRPC introspection services:

- `grpc-compio-health`: `grpc.health.v1.Health` (`Check`, `Watch`, `List`), and client helpers.
- `grpc-compio-reflection`: `grpc.reflection.v1` and the older `v1alpha`, for `grpcurl`, `grpc_cli` and Postman.

```mermaid
flowchart LR
  app["your code (any thread)"] -- set_service_status --> rep["HealthReporter (Send + Sync)"]
  rep --> c0["slot 0: HealthServer"]
  rep --> c1["slot 1: HealthServer"]
  c0 -- Watch stream --> cli["balanced Channel: calls only SERVING servers"]
```

## Serve health

The `HealthReporter` holds every status. It is `Send + Sync`: keep one for the process, and update it from whichever thread knows. Each slot makes its own service from it:

```rust
use grpc_compio::server::Server;
use grpc_compio_health::{HealthReporter, ServingStatus};

let reporter = HealthReporter::new();           // "" (the whole server) starts SERVING
reporter.set_service_status("echo.Echo", ServingStatus::NotServing);

// On each slot:
Server::builder()
    .listen(addr)
    .add_service(reporter.service().into_server())
    .add_service(EchoServer::new(MyEcho::default()))
    .serve()
    .await?;

// Later, from any thread:
reporter.set_serving::<EchoServer<MyEcho>>();  // by NamedService
reporter.shutdown();                            // everything NOT_SERVING while draining
```

- `Check` answers the status, or `NOT_FOUND` for a service the reporter never heard of.
- `Watch` sends the status at once and again on each change; an unknown service is `SERVICE_UNKNOWN` and the stream stays open. When its server's graceful shutdown starts, the stream ends with `CANCELLED` (as grpc-go's and gRPC C++'s `Watch` end), so open watches don't hold the shutdown up; call `reporter.shutdown()` before it so watchers hear `NOT_SERVING` first.
- `List` answers every known service.

Ask a server with `grpc_compio_health::client::check(&client, "echo.Echo")` or wait with `client::wait_until_serving`.

## Client-side health checks (gRFC A17)

A balanced channel can watch each server's health and send calls only to servers that report a service `SERVING`. Turn it on with the service config's `healthCheckConfig.serviceName`, set on the endpoint:

```rust
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::client::service_config::ServiceConfig;

let config = r#"{"healthCheckConfig": {"serviceName": "echo.Echo"}}"#.parse::<ServiceConfig>()?;
let endpoint = |addr: &str| {
    Endpoint::from_shared(addr.to_owned())
        .unwrap()
        .health_check_service(config.health_check_service_name())
};
let channel = Channel::balance_list([endpoint("http://10.0.0.1:50051"), endpoint("http://10.0.0.2:50051")]);
```

| The server reports | The address is | Calls |
|---|---|---|
| nothing yet (stream just opened) | `Connecting` | wait |
| `SERVING` | `Ready` | go to it |
| `NOT_SERVING`, `UNKNOWN`, `SERVICE_UNKNOWN` | `TransientFailure` | skip it |
| `UNIMPLEMENTED` (no health service) | `Ready` | go to it; checking is off for that connection |

- One `Health/Watch` stream runs on each connection while it is up; a stream that ended reopens at once if it had answered, else after a backoff.
- `Channel::state` follows: `TransientFailure` while no address is healthy, so calls fail with `UNAVAILABLE` unless they wait for ready.
- `""` checks the whole server. `pick_first` channels (`Endpoint::connect_lazy`, `Channel::from_endpoint`) don't check health, as in gRPC.

## Serve reflection

Hand the encoded `FileDescriptorSet` of each service to the builder once; every slot adds both versions:

```rust
use grpc_compio_reflection::server::Builder;

let reflection = Builder::configure()
    .register_encoded_file_descriptor_set(echo_pb::FILE_DESCRIPTOR_SET)
    .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
    .build()?;                                 // Send + Sync: share it across slots

Server::builder()
    .add_service(reflection.v1())
    .add_service(reflection.v1alpha())
    // ... your services
```

Then `grpcurl -plaintext localhost:50051 list` and `grpcurl -plaintext localhost:50051 describe echo.Echo` work without `.proto` files. Generate the descriptor set with `grpc-compio-build`'s `file_descriptor_set_path`, as the health crate does.

## See also

- [client](../client/SKILL.md): balancing, connectivity state and service config.
- [server](../server/SKILL.md): serving on every slot and graceful shutdown.
- API docs: [grpc-compio-health](https://docs.rs/grpc-compio-health), [grpc-compio-reflection](https://docs.rs/grpc-compio-reflection).
