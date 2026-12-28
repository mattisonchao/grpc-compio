# grpc-compio-fault

Fault injection for [grpc-compio](https://github.com/mattisonchao/grpc-compio)
clients, with the semantics of xDS's `HTTPFault` filter (gRFC A33): delay a
share of calls, abort a share with a status, take either from request
headers, and cap how many faults are active at once.

```rust,ignore
use grpc_compio_fault::{FaultConfig, FaultDelay, FaultInjector, FaultInterceptor};

let config = FaultConfig::new().delay(delay);
let channel = channel.interceptor(FaultInterceptor::new(FaultInjector::new(config)));
```

`grpc-compio-xds` configures it from xDS routes.
