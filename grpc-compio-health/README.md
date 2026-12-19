# grpc-compio-health

The [gRPC health checking service](https://github.com/grpc/grpc/blob/master/doc/health-checking.md)
(`grpc.health.v1.Health`) for [grpc-compio](https://github.com/mattisonchao/grpc-compio):
`Check`, `List` and `Watch`, a `HealthReporter` that any thread can update,
and a client.

```rust,ignore
use grpc_compio_health::{HealthReporter, HealthServer};

let reporter = HealthReporter::new(); // Send + Sync: share it with every core
reporter.set_serving::<GreeterServer<MyGreeter>>();

// On each core:
Server::builder()
    .add_service(HealthServer::new(reporter.service()))
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve(addr)
    .await?;
```
