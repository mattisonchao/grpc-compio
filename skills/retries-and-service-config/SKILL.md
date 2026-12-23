---
name: retries-and-service-config
description: Give a channel a gRPC service config (per-method timeouts, wait-for-ready, message limits), retry or hedge failed calls with backoff, pushback and throttling, keep idle channels cheap, resolve targets by scheme, and (unstable, hidden API) hook every call with a ConfigSelector and RouteFilter. Use when a client must survive transient failures or follow a service config.
---

# Retries, hedging and service config

A **service config** is the JSON a service owner publishes to tell clients how to call it: per-method timeouts, retry or hedging policies, message limits, and a throttle that stops retry storms. grpc-compio follows the gRPC format (gRFCs A6 and A2).

## Giving a channel its config

```rust
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint};

let config = r#"{
  "methodConfig": [{
    "name": [{"service": "echo.Echo"}],
    "timeout": "2s",
    "retryPolicy": {
      "maxAttempts": 3,
      "initialBackoff": "0.05s",
      "maxBackoff": "0.2s",
      "backoffMultiplier": 2,
      "retryableStatusCodes": ["UNAVAILABLE", "RESOURCE_EXHAUSTED"]
    }
  }],
  "retryThrottling": {"maxTokens": 10, "tokenRatio": 0.1}
}"#.parse::<ServiceConfig>()?;
let channel = Channel::from_endpoint(
    Endpoint::from_static("http://127.0.0.1:50051").service_config(config),
);
```

`json.parse::<ServiceConfig>()` (or `ServiceConfig::from_json`) checks the whole config. Its error lists every invalid field, and `field_errors()` returns them as `(path, message)` pairs.

| Field | Meaning |
|---|---|
| `methodConfig[].name[]` | `{"service", "method"}`; no `method` means the whole service, `{}` means every method. The exact method wins, then the service, then `{}`. |
| `timeout` | Duration like `"1.5s"`. The shortest of the call's own deadline, the endpoint timeout and this wins. |
| `waitForReady` | Calls wait for a connection instead of failing fast (also if the request asks for it). |
| `maxRequestMessageBytes`, `maxResponseMessageBytes` | Message limits; the smaller of these and the channel's own wins. |
| `retryPolicy` or `hedgingPolicy` | One of them per method, not both. |
| `retryThrottling` | `maxTokens` (0 to 1000) and `tokenRatio`, per channel. |

## Retries

```mermaid
sequenceDiagram
    participant C as Call
    participant S as Server
    C->>S: attempt 1
    S-->>C: UNAVAILABLE (no response headers)
    Note over C: retryable code, tokens left, attempts left: wait backoff
    C->>S: attempt 2 with grpc-previous-rpc-attempts: 1
    S-->>C: response headers
    Note over C: committed: no more retries for this call
    S-->>C: messages, OK
```

- **When a failed attempt is retried.** These checks run in order:
  1. Server pushback: the `grpc-retry-pushback-ms` trailer. A value of 0 or more means retry after exactly that many milliseconds. A negative or unreadable value means never retry.
  2. The status code is in `retryableStatusCodes`.
  3. The throttle has tokens.
  4. Attempts are left. `maxAttempts` is at least 2, and values above 5 are capped to 5.
- **Backoff.** `min(initialBackoff × multiplier^n, maxBackoff)`, with ±20% jitter. Pushback resets `n`.
- **Commit.** Once an attempt receives response headers, the call is committed to it and is never retried again. The same happens once the buffered request is too big to replay.
- **Replay buffer.** `Endpoint::retry_buffer_size(per_call, per_channel)` sets how much request data is kept for replay: 256 KiB per call and 16 MiB per channel by default.
- **Retry header.** Every attempt after the first carries `grpc-previous-rpc-attempts: N`.
- **Transparent retry.** A stream the server refused before its application saw it (`REFUSED_STREAM`, or excluded by GOAWAY) is retried once. This happens even without a policy and does not count against `maxAttempts`.

## Hedging

```json
"hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "0.05s", "nonFatalStatusCodes": ["UNAVAILABLE"]}
```

- **Attempts.** A new attempt starts every `hedgingDelay` until `maxAttempts` are running. The first attempt to commit wins, and the others are cancelled.
- **Non-fatal codes** send the next attempt at once, or after the server's pushback.
- **Any other code** fails the call and cancels the rest.
- **Stopping.** Throttling, or pushback that says "do not retry", stops new hedges.

Hedge only idempotent methods: the server may run the call several times. Mark them in the proto with `option idempotency_level = IDEMPOTENT;` (or `NO_SIDE_EFFECTS`): generated clients then mark their calls with `Request::set_idempotent`, which also lets them go out in HTTP/3 0-RTT early data (see [transports](../transports/SKILL.md)).

## Throttling

Each channel has a token bucket that starts full with `maxTokens`. Every retryable failure takes a token, and every success gives back `tokenRatio`. Retries and hedges only go out while more than half the tokens remain, so a struggling server sees fewer of them.

## Idle channels and targets

- **Idle timeout.** `Endpoint::idle_timeout(d)` closes the connections of a channel that has had no calls for `d` (30 minutes by default; `None` never). The next call, or `state(true)`, reconnects. The resolver keeps running.
- **Target strings.** `Channel::from_target("dns:///echo.internal:50051")` resolves by scheme through the default `ResolverRegistry`: `dns` (also used when there is no scheme), `ipv4`, `ipv6`, `unix` and `passthrough`. The default port is 443.
- **Your own schemes.** Implement `ResolverBuilder` (in the hidden, unstable `grpc_compio::client::__internal` module), `register` it in a registry, and call `Channel::from_target_with(target, &registry, policy, |endpoint| endpoint)`.

## Per-call config and call filters

**Unstable.** `ConfigSelector`, `CallConfig`, `RouteFilter` and the rest live in the hidden `grpc_compio::client::__internal` module, for grpc-compio's own crates (xDS builds its routes and HTTP filters on them). They are not in the docs and can change in any release.

A `ConfigSelector` decides each call's settings from its method and metadata. A `ServiceConfig` is one; install your own with `channel.set_config_selector(selector)`. It replaces the service config's method settings, so it must set its own timeout and policies.

```rust
use std::rc::Rc;

use grpc_compio::client::__internal::{CallConfig, RouteFilter, ConfigSelector};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::Status;

struct WithFilter(Rc<dyn RouteFilter>);

impl ConfigSelector for WithFilter {
    fn select(&self, _path: &str, _metadata: &MetadataMap) -> Result<CallConfig, Status> {
        let mut config = CallConfig::default();
        config.timeout = Some(std::time::Duration::from_secs(5));
        config.filters = vec![self.0.clone()];
        Ok(config)
    }
}
```

A `RouteFilter` makes a `RouteFilterCall` per call, with these hooks:

```mermaid
flowchart LR
    st["start: proceed / fail / after(delay)"] --> rh["on_request_headers (each attempt)"]
    rh --> sh["on_response_headers (committed attempt)"]
    sh --> en["on_end (final status)"]
```

- `start` runs once, before a connection is picked. It can let the call proceed, fail it, or delay it. The delay counts against the call's deadline, and the delays of several filters add up.
- **Errors.** Returning an error from a selector or a hook fails the call with that status.
- **Fault injection.** Fault injection (gRFC A33) is a call filter of this kind.

## See also

- [client](../client/SKILL.md): endpoints, channels, deadlines and connectivity.
- API: [`grpc_compio::client::service_config`](https://docs.rs/grpc-compio/latest/grpc_compio/client/service_config/).
