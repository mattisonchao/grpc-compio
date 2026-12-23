# grpc-compio-xds

xDS for [grpc-compio](https://github.com/mattisonchao/grpc-compio): point
clients and servers at an xDS control plane (Istio, Traffic Director, your
own) instead of DNS.

- The xDS client: bootstrap (gRFCs A27, A47), ADS with ACK/NACK, federation
  and fallback (A71), and validated LDS, RDS, CDS and EDS resources.
- The `xds:` resolver: routing (A28), timeouts (A31), retries (A44), ring
  hash (A42), fault injection (A33) and stateful sessions (A55, A60).
- The cluster policies: the cluster manager, CDS, priorities, outlier
  detection, cluster impl (drops, circuit breaking) and override host.
- Load reporting (LRS), the client status dump (CSDS), xDS credentials (A29)
  and xDS-enabled servers (A36) with RBAC from xDS.

```rust,ignore
use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio_xds::bootstrap::Bootstrap;
use grpc_compio_xds::client::XdsClient;
use grpc_compio_xds::lb::LoadStore;
use grpc_compio_xds::resolver::XdsResolver;

let client = XdsClient::new(Bootstrap::from_env()?);
let resolver = XdsResolver::new(&client, "xds:///my-service")?.load_store(Rc::new(LoadStore::default()));
let channel = Channel::balance_with(
    Endpoint::from_static("http://my-service"),
    resolver,
    Policy::default(), // the resolver's service config picks the policies
);
```

See the `xds` skill in the repository for a walkthrough.
