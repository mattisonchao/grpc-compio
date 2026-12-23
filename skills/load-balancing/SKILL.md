---
name: load-balancing
description: Choose how a balanced channel spreads calls (round_robin, weighted_round_robin, least_request, ring_hash, outlier_detection, priority, weighted_target, wrr_locality, random_subsetting) from a loadBalancingConfig, and (unstable, hidden API) write and register your own policy. Use when pick_first and round_robin are not enough.
---

# Load balancing

A balanced channel gets **endpoints** from its resolver; its **policy** decides which to connect to and publishes a **picker** that chooses each call's endpoint. The basics (`Channel::balance_list`, `balance_with`, resolvers, `Policy::PickFirst`, `Policy::RoundRobin`, a custom `Picker`, connectivity) are in the [client](../client/SKILL.md) skill. This one covers every other policy and writing your own.

## Choosing a policy

```rust
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::DnsResolver;

let policy = Policy::from_json(
    r#"[{"least_request_experimental": {"choiceCount": 3}}, {"round_robin": {}}]"#,
)?;
let channel = Channel::balance_with(
    Endpoint::from_static("http://store:50051"),
    DnsResolver::new("store", 50051),
    policy,
);
```

- `Policy::from_json` takes a `loadBalancingConfig` list and uses the first policy it knows; an invalid config of that policy is an error. `Policy::from_service_config(&config)` reads it from a service config (more on service configs in [retries-and-service-config](../retries-and-service-config/SKILL.md)).
- A resolver can send a service config with its endpoints (`ResolverUpdate::with_service_config(json)`); its policy then replaces the channel's. An invalid one keeps the last valid one.
- Changing policy is graceful: the new one is built beside the old, and takes over once it stops connecting, so calls never fail for it.

The example runs three backends and a client that makes 30 calls under any config:

```text
cargo run -p skill-load-balancing --bin lb-backends
cargo run -p skill-load-balancing --bin lb-client -- '[{"ring_hash_experimental": {"requestHashHeader": "x-user"}}]'
```

## The policies

| Name in `loadBalancingConfig` | Calls go to | Config (defaults) |
|---|---|---|
| `weighted_round_robin` | Endpoints in turn, by weights from their ORCA load reports | `blackoutPeriod` 10s, `weightExpirationPeriod` 180s, `weightUpdatePeriod` 1s, `errorUtilizationPenalty` 1.0 |
| `least_request_experimental` | The least busy of `choiceCount` sampled endpoints | `choiceCount` 2 (2 to 10) |
| `ring_hash_experimental` | The endpoint the call's hash lands on; endpoints connect when needed | `minRingSize` 1024, `maxRingSize` 4096, `requestHashHeader` |
| `outlier_detection_experimental` | Its `childPolicy`, minus endpoints ejected for failing | `interval` 10s, `baseEjectionTime` 30s, `maxEjectionPercent` 10, `successRateEjection`, `failurePercentageEjection` |
| `priority_experimental` | The highest priority child that works; fails over after 10s | `children`, `priorities` |
| `weighted_target_experimental` | A ready child at random, by its `weight` | `targets: {name: {weight, childPolicy}}` |
| `wrr_locality_experimental` | Localities by their weight, then `childPolicy` | `childPolicy` |
| `random_subsetting_experimental` | `childPolicy` over a per-client subset of `subsetSize` endpoints | `subsetSize`, `childPolicy` |

What the policies need from you:

- **weighted_round_robin** reads the ORCA load report each response carries: wrap the backends' services in `BackendMetrics` (see [observability](../observability/SKILL.md)). Without reports, endpoints share calls equally.
- **ring_hash** hashes the `requestHashHeader` values, or a `RequestHash` the call carries: `request.extensions_mut().insert(lb::RequestHash(h))`. With neither, a call goes to any ready endpoint.
- **priority** and **weighted_target** route endpoints to children by path: the resolver sends `ResolvedEndpoint::new(addrs).with_path(["child"])`. **wrr_locality** reads a `lb::Locality` attribute: `.with_attribute(Locality::new("zone-a", 3))`.

Policies nest. A resolver sends each endpoint with a path, and each parent hands its children the endpoints under their name:

```mermaid
flowchart TD
    P["priority_experimental"] --> H["child: primary"]
    P --> B["child: backup"]
    H --> W["weighted_target"]
    W --> A["target a, weight 1: round_robin"]
    W --> C["target b, weight 3: round_robin"]
    B --> R["round_robin"]
```

Here calls go to `primary` while any of its endpoints works, a quarter to target `a` and three quarters to `b`; when `primary` fails, they move to `backup`, and back when `primary` recovers.

## Writing your own policy

The policy API is what the built-in policies and the xDS, RLS and grpclb crates use. It lives in the hidden `grpc_compio::client::__internal` module: it is not in the docs and can change in any release, with no semver promise. Applications pick a `Policy` or write a `Picker` instead. A policy is a state machine on the channel's slot: the channel tells it what happened, and it answers through an `Output`.

```mermaid
sequenceDiagram
    participant Ch as Channel
    participant P as LoadBalancer
    Ch->>P: update(endpoints, config)
    P->>Ch: out.connect(id)
    Ch->>P: endpoint_state(id, Ready)
    P->>Ch: out.publish(Ready, picker)
    Note over Ch: each call: picker.pick(args)
```

- **`LoadBalancer`**: `update`, `endpoint_state` and `exit_idle`; optionally `load_report`, `timer` and `poll_timeout`. Answers: `out.connect(id)`, `out.cancel(id)` (stop an attempt in flight), `out.publish(state, picker)`, `out.request_resolution()`. `Output` is `#[non_exhaustive]`: make one with `Output::default()`.
- **`EndpointPicker`**: `pick(&PickArgs) -> PickResult`: `Ready(Picked)`, `Queue`, `Connect(id)`, `ExitIdle` or `Fail(status)`. `PickArgs` has the method, metadata and request extensions. `Picked::with_metadata(map)` adds headers to the call.
- **`PolicyBuilder` and `LbConfig`**: the builder names the policy and parses its JSON (report bad fields with `errors.add(..)`); the config builds the policy from a `BuildContext`. Work the policy runs on its own (a lookup) calls `ctx.waker().wake()` when done, and the channel runs the policy's timer.
- **Children**: `ChildManager` runs children by endpoint path, `GracefulSwitch` swaps a child's policy, and `EndpointShardingConfig` and `LazyConfig` build a child per endpoint, or a child that connects on the first call.

Register the policy and give the registry to the channel through its resolver (`__internal::WithRegistry`); configs can then name it, including one the resolver sends:

```rust
let mut registry = Registry::default();
registry.register(MyPolicy);
let policy = Policy::from_json_with(&registry, r#"[{"my_policy": {}}]"#)?;
let channel = Channel::balance_with(template, WithRegistry::new(resolver, registry), policy);
```

A complete minimal policy is in the [`lb` module documentation](https://docs.rs/grpc-compio/latest/grpc_compio/client/lb/).

## Interop

`just interop-lb` runs pick_first, round_robin and a service-config round_robin from grpc-compio's client against several grpc-go, gRPC C++ and grpc-compio servers at once.
