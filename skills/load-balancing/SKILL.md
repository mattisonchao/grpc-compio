---
name: load-balancing
description: Pick a load-balancing policy for a balanced channel (pick_first, round_robin, weighted_round_robin, least_request, ring_hash, outlier_detection, priority, weighted_target, wrr_locality, random_subsetting) by Policy or by loadBalancingConfig, and write and register your own policy with the grpc_compio::client::lb API. Use when calls must be spread across many backends in a specific way.
---

# Load-balancing policies

A balanced channel gets **endpoints** from its resolver. Its **policy** decides which endpoints to connect to and publishes a **picker**, which chooses the endpoint of each call.

```mermaid
flowchart LR
    r["resolver: endpoints (+ service config)"] --> p["policy (a state machine on the channel's core)"]
    sc["subchannel states, load reports"] --> p
    p -- "connect" --> sc
    p -- "picker" --> call["each call: pick an endpoint"]
```

## Choosing a policy

```rust
use grpc_compio::client::{Channel, DnsResolver, Endpoint, Policy};

let policy = Policy::from_json(r#"[{"least_request_experimental": {"choiceCount": 3}}, {"round_robin": {}}]"#)?;
let channel = Channel::balanced(Endpoint::from_static("http://store:50051"), DnsResolver::new("store", 50051))
    .policy(policy)
    .build();
```

- **`Policy::from_json`** takes a `loadBalancingConfig` list and uses the first policy it knows. `Policy::from_service_config(&config)` reads it from a service config (falling back to the deprecated `loadBalancingPolicy`, then `pick_first`).
- **`Policy::PickFirst`** (the default), **`Policy::RoundRobin`** and **`Policy::custom(picker)`** still work.
- **The resolver can override it.** A resolver can send a service config with its endpoints (`ResolverUpdate::with_service_config(json)`), and its policy then wins. An invalid config keeps the last good one; with none, calls fail.
- **Switching policies.** A change of policy is graceful: the new policy is built beside the old one, and takes over once it has stopped connecting.

## The policies

| `loadBalancingConfig` name | Does | Config, with defaults |
|---|---|---|
| `pick_first` | One connection, to the first address that works | `shuffleAddressList: false` |
| `round_robin` | Every ready endpoint in turn | none |
| `weighted_round_robin` | In turn, weighted by `qps / (utilization + eps/qps × penalty)` from the backends' ORCA reports | `blackoutPeriod` 10s, `weightExpirationPeriod` 180s, `weightUpdatePeriod` 1s (at least 100ms), `errorUtilizationPenalty` 1.0 |
| `least_request_experimental` | Samples `choiceCount` ready endpoints, takes the one with fewest calls in flight | `choiceCount` 2 (2 to 10) |
| `ring_hash_experimental` | Consistent hashing: the same hash goes to the same endpoint | `minRingSize` 1024, `maxRingSize` 4096 (both capped at 4096), `requestHashHeader` |
| `outlier_detection_experimental` | Wraps `childPolicy` and ejects endpoints that fail more than the rest | `interval` 10s, `baseEjectionTime` 30s, `maxEjectionTime` 300s, `maxEjectionPercent` 10, `successRateEjection`, `failurePercentageEjection` |
| `priority_experimental` | Calls go to the highest-priority child that works; fails over after up to 10s | `children`, `priorities` (both required) |
| `weighted_target_experimental` | Picks a child at random in proportion to its `weight` | `targets: {name: {weight, childPolicy}}` |
| `wrr_locality_experimental` | Spreads calls by the weight of each endpoint's locality | `childPolicy` |
| `random_subsetting_experimental` | The child sees only `subsetSize` of the endpoints, chosen per client | `subsetSize`, `childPolicy` (both required) |

What some policies need from you:

- **Weighted round robin.** It needs backends that send per-call ORCA load reports: wrap their services in `BackendMetrics` (see [observability](../observability/SKILL.md)). An endpoint without a usable weight yet (or whose reports expired) gets the mean weight of the others; with no weights at all, endpoints share calls equally.
- **Ring hash.**
  - With `requestHashHeader`, the call's values of that header (joined with `,`) are hashed. The header must not be a `-bin` header.
  - Without it, put the hash in the request: `request.extensions_mut().insert(lb::RequestHash(hash))`.
  - With neither, the call goes to any ready endpoint.
  - Endpoints connect only when a call needs them.
- **Priority and weighted target.** Their children are chosen by endpoint **path**, so the resolver sends `ResolvedEndpoint::new(addrs).with_path(["child-name"])`. Endpoints can also carry a `with_weight(w)`, a `with_hash_key(..)` and typed attributes such as `lb::Locality`.

## Writing your own policy

The `grpc_compio::client::lb` module is the same API the built-in policies use. It is marked unstable.

```mermaid
sequenceDiagram
    participant Ch as Channel
    participant P as LoadBalancer
    Ch->>P: update(endpoints, config, now, out)
    P->>Ch: out.connect(id)
    Ch->>P: endpoint_state(id, Ready, now, out)
    P->>Ch: out.publish(Ready, picker)
    Note over Ch: each call: picker.pick(args) -> Ready / Queue / Fail
```

Your policy needs three pieces:

- **`LoadBalancer`**, a sans-IO state machine on the channel's core:
  - The channel calls `update`, `endpoint_state` and `exit_idle`; `load_report`, `timer` and `poll_timeout` are optional.
  - The policy answers through `Output`: `connect(id)`, `publish(state, picker)`, `request_resolution()`.
- **`EndpointPicker`**: `pick(&PickArgs) -> PickResult`. The result is `Ready(Picked)`, `Queue`, `Connect(id)`, `ExitIdle` or `Fail(status)`. `PickArgs` has the method path, metadata, extensions and the request hash.
- **`PolicyBuilder` and `LbConfig`**:
  - `PolicyBuilder` names the policy and parses its JSON config. Report errors with `errors.add(..)`.
  - The `LbConfig` it returns builds the balancer.
  - Register it with `let mut registry = Registry::default(); registry.register(MyPolicy);`, then `Channel::balanced(..).registry(registry)`. Your policy can now be named in any `loadBalancingConfig`, including one the resolver sends.

**Policies with children.** `ChildManager` runs children by endpoint path and keeps removed children for 15 minutes in case they come back; `Output::absorb` merges a child's output into yours. `GracefulSwitch` swaps a child's policy without dropping calls. A complete minimal policy is in the `lb` module's documentation.

## See also

- [client](../client/SKILL.md): balanced channels, resolvers and connectivity.
- [retries-and-service-config](../retries-and-service-config/SKILL.md): the rest of the service config.
- [observability](../observability/SKILL.md): ORCA load reports for weighted round robin.
- API: [`grpc_compio::client::lb`](https://docs.rs/grpc-compio/latest/grpc_compio/client/lb/).
