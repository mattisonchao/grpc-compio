# grpc-compio-grpclb

The grpclb load-balancing policy for
[grpc-compio](https://github.com/mattisonchao/grpc-compio) clients (gRFCs
[A5](https://github.com/grpc/proposal/blob/master/A5-grpclb-in-dns.md) and
[A26](https://github.com/grpc/proposal/blob/master/A26-grpclb-selection.md)),
as gRPC C++ runs it.

A grpclb balancer tells clients which backends to use. The client asks it
for a server list on a long-lived `BalanceLoad` call (`grpc.lb.v1`) and
spreads calls over the list's backends with `round_robin` or `pick_first`.
Each call carries its backend's `lb-token`, the calls the list says to drop
fail, and the client reports its calls back at the interval the balancer
asks for.

- **Selecting it:** a service config names it, e.g.
  `{"loadBalancingConfig": [{"grpclb": {"childPolicy": [{"round_robin": {}}]}}]}`
  (`serviceName` overrides the name sent to the balancer).
- **Finding the balancers:** the resolver hands them to the policy as a
  `GrpclbBalancers` attribute. grpc-compio's DNS resolver looks up
  `_grpclb._tcp.<host>` SRV records once SRV queries are on (feature
  `dns-records`, `Endpoint::dns_srv_queries(true)`).
- **Fallback:** calls go to the resolver's own backends until the first
  server list (10 s by default), when the balancer call fails before one,
  when the balancer sends a fallback response, and when every backend fails
  while the balancer gives no list.

```rust
use grpc_compio::client::__internal::Registry;
use grpc_compio_grpclb::GrpclbPolicy;

let mut registry = Registry::default();
registry.register(GrpclbPolicy::new("my-service.example.com"));
```

The defaults are gRPC C++'s: a 10 s fallback timeout, a 10 s subchannel
cache interval, no deadline on the balancer call, and a balancer call
started again after 1 s × 1.6 per attempt, up to 120 s, with 20% jitter.
