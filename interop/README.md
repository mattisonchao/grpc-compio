# Interop tests

grpc-compio is tested against the official gRPC implementations with gRPC's
cross-implementation interop suite
([interop-test-descriptions.md](https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md)).
Every case runs in both directions: our client against each official server,
and each official client against our server.

| Implementation | Source | Client and server |
| --- | --- | --- |
| gRPC C++ (the reference) | [grpc/grpc](https://github.com/grpc/grpc) `test/cpp/interop` | `interop_client`, `interop_server` |
| grpc-go | [grpc/grpc-go](https://github.com/grpc/grpc-go) `interop` | `interop/client`, `interop/server` |
| tonic | [grpc/grpc-rust](https://github.com/grpc/grpc-rust) `interop` | `client --codec=prost`, `server --codec=prost` |
| grpc crate | [grpc/grpc-rust](https://github.com/grpc/grpc-rust) `interop` | `client --codec=protobuf`, `server --codec=protobuf` |

All versions are pinned in [versions.env](versions.env).

## Layout

| Path | What |
| --- | --- |
| `interop/proto/` | gRPC's interop protos, vendored ([proto/README.md](proto/README.md)) |
| `interop/versions.env` | pinned versions of every implementation and of h2spec |
| `interop/cpp/Dockerfile` | builds the gRPC C++ interop binaries and `grpc_cli` with Bazel |
| `interop/dotnet/Dockerfile` | builds grpc-dotnet's interop client and server (Kestrel, MsQuic) for HTTP/3 |
| `interop/go/connect-h3/` | our HTTP/3 interop client and server on connect-go and quic-go (its own Go module) |
| `interop/go/introspect/` | our health and reflection peer, built against the pinned grpc-go |
| `interop/go/richerror/` | our rich error details peer, built against the pinned grpc-go |
| `interop/go/steer/`, `interop/java/`, `interop/node/` | the steering interop clients for grpc-go, grpc-java and grpc-js |
| `interop/go/tracepeer/` | our trace propagation peer (gRFC A72), built against the pinned grpc-go |
| `interop/java/tracepeer/` | our trace propagation peer against grpc-java, built in Docker with Gradle |
| `interop/rust/Cargo.lock` | lock file for the grpc-rust interop build (upstream has none) |
| `interop/compio/` | grpc-compio's own interop client and server |
| `interop/.cache/` | sources, binaries, logs (not in git; `INTEROP_CACHE` moves it) |
| `scripts/interop/build-{go,rust,cpp,dotnet}.sh` | build the official clients and servers |
| `scripts/interop/introspect.sh` | health and reflection, both ways, with grpc-go and gRPC C++ |
| `scripts/interop/richerror.sh` | rich error details (`google.rpc.Status`, grpc-compio-types), both ways, with grpc-go |
| `scripts/interop/http3.sh` | gRPC over HTTP/3, both ways, with grpc-dotnet and connect-go |
| `scripts/interop/tracing.sh` | trace propagation (gRFC A72), both ways, with grpc-go and grpc-java |
| `scripts/interop/http3.sh` | gRPC over HTTP/3, both ways, with grpc-dotnet |
| `scripts/interop/run.sh` | run interop cases, grouped by release phase, with one client against one server |
| `scripts/interop/validate.sh` | run every client against every server and print a table |
| `scripts/interop/steer.sh` | steering: stock Go, Java and Node clients steer calls to their owner core |
| `scripts/interop/build-steer.sh` | build the Java and Node steering clients (Docker) |
| `scripts/interop/lb.sh` | load balancing: our client against several servers of one implementation |
| `scripts/interop/fetch-h2spec.sh` | fetch the pinned h2spec for HTTP/2 conformance of our server |
| `scripts/interop/update-protos.sh` | re-vendor the protos after a version bump |
| `.github/workflows/interop.yml` | the same, on GitHub Actions (manual runs) |

## Running

```sh
scripts/interop/build-go.sh      # needs Go
scripts/interop/build-rust.sh    # needs cargo, cmake and a C++ compiler
scripts/interop/build-cpp.sh     # needs Docker; the first build takes a long time
scripts/interop/build-dotnet.sh  # needs Docker; for the HTTP/3 interop

# One client against one running server:
interop/.cache/bin/go-interop-server --port=10000 &
scripts/interop/run.sh -s localhost:10000 -- interop/.cache/bin/rust-interop-client --codec=prost

# The whole matrix:
scripts/interop/validate.sh --phase 0.1,0.2,0.4
```

`run.sh --list` prints the cases of each phase, `--cases` runs chosen cases,
`--skip` and `--known-fail` take case lists, and `--help` shows the rest.
The C++ binaries run from the Docker image through wrapper scripts in
`interop/.cache/bin`, so they are used like the others.

### grpc-compio's own client and server

They live in `interop/compio`, with code generated from the vendored protos
by grpc-compio-build. Build them with
`just interop-build`; the scripts find them at
`target/release/interop-client` and `interop-server`, or wherever
`COMPIO_INTEROP_CLIENT` and `COMPIO_INTEROP_SERVER` point. They take the same
flags as the official ones (`--server_host`, `--server_port`, `--test_case`,
the soak flags; `--port`), and the server also `--max_concurrent_streams`.

```sh
# Our server, started on the --server port for the run, against the Go client:
scripts/interop/run.sh -s localhost:10000 --compio-server -- interop/.cache/bin/go-interop-client
# Our client against a running server:
scripts/interop/run.sh -s localhost:10000 --compio-client
# Everything, with grpc-compio as the `compio` implementation (builds it first):
just interop
```

### Observability (metrics)

```sh
just interop-obs                  # or: scripts/interop/obs.sh [--cases a,b] [--out DIR]
```

gRPC C++'s observability interop client and xDS interop server
(`interop/cpp/observability.Dockerfile`) record gRFC A66 metrics with gRPC's
OpenTelemetry plugin and export them to Prometheus, on a port `obs.sh` finds
from the sockets they listen on. `obs.sh` compares, as metric families and
label sets:

- grpc-compio's client (`interop-client --metrics_file`) against the C++
  client, both calling the C++ server, for each case;
- grpc-compio's server (`interop-server --metrics_file`) against what the C++
  client saw of the same calls: the same methods and statuses, with the
  client's sent bytes as the server's received ones;
- grpc-compio's server against the C++ xDS server, both called by
  grpc-compio's client, for the cases that server implements (EmptyCall,
  UnaryCall and an unimplemented method). The xDS server takes 10-15 s to
  start serving.

`grpc.client.call.duration` is listed, not compared: the C++ plugin leaves it
off by default. Observability logging exports only to Google Cloud Logging in
every official implementation, so it isn't covered here.

### Trace propagation (gRFC A72)

```sh
scripts/interop/build-go.sh; scripts/interop/build-java-tracepeer.sh   # the peers (Java: Docker)
just interop-tracing              # or: scripts/interop/tracing.sh [--peers go,java] [--propagators w3c,bin]
```

One trace through grpc-compio and each of grpc-go and grpc-java, both ways:
grpc-compio's client → the peer's server → grpc-compio's server, and the
peer's client → grpc-compio's server → the peer's server, each relaying the
call from inside its server span. The peers (`interop/go/tracepeer`, built
against the pinned grpc-go with its OpenTelemetry plugin;
`interop/java/tracepeer/CompioTracePeer.java`, built in Docker by
`scripts/interop/build-java-tracepeer.sh` against the pinned grpc-java with its
OpenTelemetry module; and `interop-tracepeer`) export every span as
a JSON line; `interop-tracepeer check` asserts one trace ID, one root, every
parent present, and each server span a child of the calling attempt in the
other process. It runs with W3C `traceparent` and with `grpc-trace-bin`.

### Load balancing

gRPC's interop descriptions use one server, so load balancing has cases of
its own in grpc-compio's client, taking every server in
`--server_addresses`: `lb_pick_first` (every call to the first server that
is up), `lb_round_robin` (calls in turn, exactly evenly) and
`lb_service_config` (round_robin chosen by a service config's
`loadBalancingConfig`). `lb.sh` runs each against three servers of every
built implementation (Go, C++, grpc-compio), with a dead address first:

```sh
just interop-lb            # or: scripts/interop/lb.sh -i go,cpp
```

The 0.5 policies have cases too, each chosen by a service config:

| Case | Policy | Checks | Servers |
| --- | --- | --- | --- |
| `lb_least_request` | `least_request_experimental`, choiceCount 3 | a call held open on one server sends later calls mostly elsewhere (under a third of its round_robin share) | Go, C++, grpc-compio |
| `lb_ring_hash` | `ring_hash_experimental`, `requestHashHeader` (gRFC A76) | each of 20 keys reaches one server every time, and the keys reach several | Go, C++, grpc-compio |
| `lb_weighted_round_robin` | `weighted_round_robin` with per-call ORCA | equal utilization, qps 100/300/100: the spread is about 20/60/20 % | grpc-compio (`--orca_per_query_qps`) |
| `lb_outlier_detection` | `outlier_detection_experimental` (failure percentage) over round_robin | one server fails every call (`--default_rpc_behavior=error-code-14`); it is ejected and calls then all succeed | grpc-compio |

Skipped, with the reason `lb.sh` prints:

- `lb_weighted_round_robin` against Go and C++: their per-call ORCA comes
  from `TestOrcaReport`, which has no qps, and weighted_round_robin weighs
  endpoints by qps (gRFC A58), so it would ignore their reports.
- `lb_outlier_detection` against Go and C++: their servers can't be made to
  fail every call.
- The Go and C++ clients as controls: their interop clients call one
  `--server_host` and don't report which server answered.
- The tree policies (priority, weighted_target, endpoint sharding, lazy,
  random subsetting): 0.6's xDS interop (`just interop-xds`) runs
  grpc-compio's xDS client, whose cluster trees are built from them.

All pass (2026-12-19).

### h2spec

```sh
h2spec="$(scripts/interop/fetch-h2spec.sh)"
"${h2spec}" -h 127.0.0.1 -p 10000 --strict
```

h2spec publishes only amd64 builds. On linux/amd64 and macOS the script
downloads the release and checks its SHA-256; elsewhere it builds the same tag
with Go.

## Cases by phase

| Phase | Cases |
| --- | --- |
| 0.1 | `empty_unary`, `cacheable_unary`, `large_unary`, `client_streaming`, `server_streaming`, `ping_pong`, `empty_stream`, `custom_metadata`, `status_code_and_message`, `special_status_message`, `unimplemented_method`, `unimplemented_service`, `cancel_after_begin`, `cancel_after_first_response`, `timeout_on_sleeping_server`, `rpc_soak`, `channel_soak`, `max_concurrent_streams_connection_scaling`, `per_rpc_creds` |
| 0.2 | `client_compressed_unary`, `server_compressed_unary`, `client_compressed_streaming`, `server_compressed_streaming`; with 0.2, `validate.sh` also runs `introspect.sh` (health `Check`, `Watch`, `List`, reflection v1 and v1alpha, client-side health checks) and `http3.sh` (the 0.1 cases over HTTP/3) |
| 0.3 | `per_call_creds` (grpc-compio's own case; the retry, hedging and retry throttling scenarios are in `retry.sh`, and the proxy cases in `proxy.sh`, below) |
| 0.4 | `orca_per_rpc`, `orca_oob` |
| 0.7 | `compute_engine_creds`, `jwt_token_creds`, `oauth2_auth_token`, `google_default_credentials`, `compute_engine_channel_credentials` (need Google Cloud credentials) |
| 0.9 | none in the case matrix: `validate.sh` runs `richerror.sh` (every standard error detail and one of an unknown type, and an error without details, read by grpc-go from grpc-compio and the other way round) |

`per_rpc_creds` and the 0.7 cases are not applicable here, as in other
implementations' CI. They need a Google service-account key, from which the
client gets an OAuth token from Google, and `per_rpc_creds` needs TLS too.
`validate.sh` always skips them.

Instead, grpc-compio's client runs `per_call_creds` against every server. It
checks three things:

- A bearer token refuses a plaintext channel (`UNAUTHENTICATED`, never sent).
- A plugin credential's metadata reaches the server on the call: the server
  echoes `x-grpc-test-echo-initial`, set to the service URL the plugin saw.
- A server that reports the token as `username` reports the one sent.
  grpc-compio's server does, with `fill_username`.

The official clients don't have the case. It passes against the Go, C++,
tonic, grpc-rust and grpc-compio servers (2026-12-18).

## Retry and hedging (0.3)

gRPC's interop test descriptions have no retry case, so `scripts/interop/retry.sh`
(`just interop-retry`) runs gRFC A6 scenarios. Each client retries or hedges
`empty_unary` under a service config (`--service_config_json`), against
grpc-compio's server started with `--default_rpc_behavior`. That flag applies
the [`rpc-behavior`](https://github.com/grpc/grpc/blob/master/doc/xds-test-descriptions.md)
header of gRPC's xDS test server to every call, for example
`succeed-on-retry-attempt-2,error-code-14`: fail with `UNAVAILABLE` until the call's
`grpc-previous-rpc-attempts` is 2.

| Scenario | Policy | Server behavior | Expect |
| --- | --- | --- | --- |
| `retry_succeeds` | retry, 3 attempts | `succeed-on-retry-attempt-2,error-code-14` | pass |
| `retry_max_attempts` | retry, 2 attempts | `succeed-on-retry-attempt-2,error-code-14` | fail (a 3rd attempt would pass) |
| `retry_non_retryable` | retry, 3 attempts | `succeed-on-retry-attempt-1,error-code-3` | fail (a retry would pass) |
| `hedging_non_fatal` | hedge, 3 attempts, 10 s delay | `succeed-on-retry-attempt-2,error-code-14` | pass within 5 s |
| `hedging_delay` | hedge, 2 attempts, 0.5 s delay | `succeed-on-retry-attempt-1,sleep-30` | pass within 10 s |
| `hedging_fatal` | hedge, 3 attempts, 10 s delay | `succeed-on-retry-attempt-1,error-code-3` | fail (a hedge would pass) |
| `retry_throttle_allows` | retry, 3 attempts; throttling, 10 tokens | `succeed-on-retry-attempt-1,error-code-14` | pass (one failure leaves 9 tokens, above 10/2) |
| `retry_throttled` | retry, 3 attempts; throttling, 2 tokens | `succeed-on-retry-attempt-1,error-code-14` | fail (one failure leaves 1 token, not above 2/2, so the retry that would pass is never sent) |

Results (2026-12-18, pinned versions): the compio, Go and C++ clients pass
every retry scenario, and the compio client passes every hedging scenario.
The compio, Go and C++ clients pass both throttling scenarios (2026-12-19);
in `retry_throttled` each fails on attempt 0, with no retry sent.

Limits of the official implementations at their pinned versions, as observed:

- **No hedging in Go or C++.** grpc-go has no hedging. gRPC C++ accepts a
  `hedgingPolicy` but makes a single attempt. The hedging scenarios are
  skipped for both.
- **The official xDS test servers can't serve these scenarios.** That is why
  the server is always grpc-compio's:
  - gRPC C++'s `xds_interop_server` refuses `succeed-on-retry-attempt-N`
    (`INVALID_ARGUMENT`, "Unsupported rpc behavior header").
  - grpc-go's `interop/xds/server` panics on a call that carries
    `succeed-on-retry-attempt-N` but no `grpc-previous-rpc-attempts`: every
    first attempt.

## HTTP CONNECT proxy (0.3)

`scripts/interop/proxy.sh` (`just interop-proxy`) sends `large_unary` to grpc-go's
interop server through our own CONNECT proxy, `interop/go/connect-proxy`
(standard library only, built by `build-go.sh` as `go-connect-proxy`). The proxy
logs one `CONNECT host:port` line per tunnel, and each case checks that line,
so a client that bypasses the proxy fails even when its call succeeds.

| Case | Proxy setting | Target |
| --- | --- | --- |
| `compio` | `grpc_proxy=http://127.0.0.1:<port>` | `localhost` |
| `go` (the control) | `HTTPS_PROXY=http://127.0.0.1:<port>` | this machine's first non-loopback address |

grpc-go never sends loopback targets through a proxy, so its case dials a
non-loopback address, and is skipped when the machine has none. Both pass
(2026-12-19).

## HTTP/3 (0.2, more peers in 0.9)

`scripts/interop/http3.sh` runs gRPC's 0.1 cases (without the soak,
credential, cache and HTTP/2-setting ones: 14 cases) over HTTP/3 and TLS.
grpc-go, grpc-java and gRPC C++ have no HTTP/3, so the peers are:

| Peer | Built by | What it is |
| --- | --- | --- |
| grpc-dotnet | `build-dotnet.sh` (Docker) | the official interop client and server, on Kestrel and MsQuic |
| connect-go | `build-go.sh` | `interop/go/connect-h3`: our interop client and server on connect-go (gRPC protocol) and quic-go's HTTP/3, with grpc-go's generated `grpc.testing` messages; versions pinned by its `go.mod` |

Each peer runs against itself first (a harness check), then against
grpc-compio in both directions; with both peers built, they run against
each other too. `--peers` picks them; by default every built one runs. All
sides use gRPC's test certificates, which grpc-dotnet's image and grpc-go's
testdata carry byte for byte.

Results (2026-12-20, linux/arm64, connect-go v1.21.1, quic-go v0.66.0): connect
to connect, grpc-compio to connect and connect to grpc-compio each pass all 14
cases. grpc-dotnet's pairs run on the Interop workflow.

## Steering stock clients to a core (0.9)

`scripts/interop/steer.sh` (`just interop-steer`) checks the recipes of
[generic-clients.md](../skills/core-routing/generic-clients.md) with stock
grpc-go, grpc-java and @grpc/grpc-js clients against grpc-compio's
`interop-steer-server` (`interop/compio`). The server runs
`grpc.testing.TestService/EmptyCall` on 4 cores and routes each call by its
`x-route-key` header (key `k` lives on core `k % 4`). Each response names,
in `x-served-core` and `x-authority`, the core that ran it and the
`:authority` it came with.

Each client runs over plaintext and over TLS (CONNECT before TLS), for keys
0 to 7:

- a call on the ordinary connection runs on the key's owner and carries
  `compio-owner-core` naming it;
- the same call on a connection steered to that core runs there, carries no
  hint, and keeps the server's real name as `:authority`;
- a connection steered past the server's cores still serves, through the
  hop (grpc-go: `ErrWrongCore` from `X-Core-Id`; Java and Node: the hint).

| Client | How it steers | Version |
| --- | --- | --- |
| grpc-go (`interop/go/steer`) | a `grpc.WithContextDialer` that sends `CONNECT core-K` | `GRPC_GO_VERSION` |
| grpc-java (`interop/java/steer`, Docker) | a `ProxyDetector` naming the server as proxy and `core-K` as target | `GRPC_JAVA_VERSION` |
| grpc-js (`interop/node/steer`, Docker) | `grpc.http_connect_target: dns:///core-K:<port>` | `GRPC_JS_VERSION` |

Over TLS, Java and Node dial `foo.test.google.fr` (the test certificate's
name, mapped to 127.0.0.1) without overrides, to check where they take the
TLS name and `:authority` from. Found on the first run (2026-12-20), and
fixed in the guide: grpc-js reads `grpc.http_connect_target` as a URI, so it
needs the `dns:///` prefix, and checks the certificate against `core-K`
unless `grpc.ssl_target_name_override` is set. grpc-java takes both from the
channel's target. All pass (2026-12-20).

## xDS (0.6)

`just interop-xds` (`scripts/interop/xds/build.sh`, then `run-all.sh`) runs
xDS clients and servers configured by grpc-compio's own control plane
(`xds-interop control-plane`, serving a JSON scenario over ADS). The peers are
grpc-go's xDS interop client and server (`go-xds-client`, `go-xds-server`)
and ours (`xds-interop client`, `backend` and `xds-server`). Client-side cases
(`run.sh`) are named `<client>-to-<backends>-<scenario>`; server-side ones
(`run-server.sh`) put grpc-go's client in front of our xDS server.

| Case | Checks |
| --- | --- |
| `go-to-go-round-robin` | the control plane, with Go alone |
| `{go-to-compio,compio-to-go}-round-robin` | round robin over two backends |
| `{go-to-compio,compio-to-go}-weighted` | weighted clusters 1:3 |
| `{go-to-compio,compio-to-go}-header-route` | a route by header |
| `{go-to-compio,compio-to-go}-fault` | fault injection aborts every call with `UNAVAILABLE` |
| `go-to-go-tls`, `compio-to-go-tls` | xDS credentials (gRFC A29): the client's cluster and the Go servers' listeners (`--secure_mode`) take mTLS from the bootstrap's `certs` provider; the listeners require a client certificate |
| `go-to-go-lrs`, `compio-to-go-lrs` | load reporting (LRS): cluster `c` reports its load to the control plane every second, and the reported successful calls add up to at least the calls made, with no failures |
| `go-to-go-csds`, `compio-to-go-csds` | CSDS (gRFC A40): the client's admin port (its stats port) dumps the listener, route configuration, cluster and endpoints it uses, each `ACKED` (`xds-interop csds`) |
| `compio-to-go-session` | stateful session affinity (gRFC A55, A60): with a cookie filter on the listener, our client (`--cookies`) sends back the cookie it was given and every call reaches one backend, though the cluster round-robins. No Go control: grpc-go's xDS client has no stateful session |
| `compio-to-go-rls` | route lookup (RLS, gRFC A28, A37): the only route goes to an RLS cluster specifier plugin, and our fake RLS server (`xds-interop rls-server`) names the cluster by the call's `x-tenant` header: every call with `x-tenant: b` reaches cluster `b`'s backend, and the RLS server saw the lookup. No Go control: grpc-go registers the plugin, but its xDS interop client doesn't link the `rls_experimental` policy |
| `go-to-compio-server-inline`, `-rds` | our xDS server (gRFC A36) with inline routes, and over RDS |
| `go-to-compio-server-rbac-allow`, `-deny` | RBAC from xDS (gRFC A41): an allowed method succeeds, a denied one fails with `PERMISSION_DENIED` |
| `go-to-compio-server-tls` | our xDS server's mTLS from xDS credentials |

All pass (2026-12-19).

## Results

Run on linux/arm64 on 2026-12-18 with the pinned versions, phases 0.1, 0.2
and 0.4 (`validate.sh --phase 0.1,0.2,0.4`). "Skipped" cases are ones a side
does not implement at its pinned version (listed in `validate.sh`), plus
`per_rpc_creds`, which needs TLS and Google credentials.

### Official implementations against each other

Every pair passes every case both sides implement: 16 pairs, no failures.

| Client \ Server | go | rust-tonic | rust-grpc | cpp |
| --- | --- | --- | --- | --- |
| go | 18 passed | 16 passed | 16 passed | 18 passed |
| rust-tonic | 11 passed | 11 passed | 11 passed | 11 passed |
| rust-grpc | 12 passed | 12 passed | 12 passed | 12 passed |
| cpp | 19 passed | 17 passed | 17 passed | 22 passed |

What the official sides lack at these versions:

- grpc-go's client has no `cacheable_unary`,
  `max_concurrent_streams_connection_scaling` or compression cases.
- grpc-rust's clients have no `cacheable_unary`, soak,
  `max_concurrent_streams_connection_scaling`, cancellation, compression or
  ORCA cases (tonic also no `timeout_on_sleeping_server`).
- The C++ client has no `cacheable_unary`.
- Only the C++ server compresses responses on request and checks compressed
  streaming messages; grpc-rust's servers send no ORCA reports; no official
  server limits a connection to two streams, as
  `max_concurrent_streams_connection_scaling` needs.
- The ORCA cases need the client's `test_backend_metrics_load_balancer`
  policy, which `run.sh` selects with `--service_config_json`.

### grpc-compio

grpc-compio's client and server (`interop/compio`, generated from the
vendored protos) run every 0.1 case except `per_rpc_creds`, and the 0.2
compression cases. `validate.sh` starts grpc-compio's server twice: with
`--max_concurrent_streams=2` for `max_concurrent_streams_connection_scaling`
alone, and without a limit for the rest (`orca_oob` keeps three streams open
on one connection). The server checks `expect_compressed` against the call's
`grpc-encoding`, not each message's flag, which its handlers don't see.

The tables below are from the 2026-12-18 run, before trailing metadata and
compression landed. Since then `custom_metadata` and the four compression
cases pass in both directions; rerun `just interop` for current numbers.

Official clients against grpc-compio's server:

| Client | Passed | Failed |
| --- | --- | --- |
| go | 15 | `custom_metadata`; `orca_per_rpc`, `orca_oob` |
| rust-tonic | 10 | `custom_metadata` |
| rust-grpc | 11 | `custom_metadata` |
| cpp | 15 | `custom_metadata`, `max_concurrent_streams_connection_scaling`; compression (4); ORCA (2) |

grpc-compio's client against the official servers:

| Server | Passed | Failed |
| --- | --- | --- |
| go | 15 | `cacheable_unary`, `custom_metadata`; `client_compressed_unary`; ORCA (2) |
| rust-tonic | 15 | `cacheable_unary`, `custom_metadata`; `client_compressed_unary` |
| rust-grpc | 15 | `cacheable_unary`, `custom_metadata`; `client_compressed_unary` |
| cpp | 15 | `cacheable_unary`, `custom_metadata`; compression (4); ORCA (2) |

Passing in both directions with every implementation: `empty_unary`,
`large_unary`, `client_streaming`, `server_streaming`, `ping_pong`,
`empty_stream`, `status_code_and_message`, `special_status_message`,
`unimplemented_method`, `unimplemented_service`, `cancel_after_begin`,
`cancel_after_first_response`, `timeout_on_sleeping_server`, `rpc_soak` and
`channel_soak` (where the official side runs them).

Open failures:

- `max_concurrent_streams_connection_scaling`: with the server limited to two
  streams per connection, the C++ client's third call waits instead of
  opening a second connection; grpc-compio's client doesn't run the case yet.
- `cacheable_unary`: needs GET requests through a caching proxy; no client
  here runs it.

The ORCA cases fail because grpc-compio doesn't send backend metrics yet.

### h2spec

`h2spec --strict` (v2.6.0) against grpc-compio's interop server: of 147
cases, 5 are skipped and 2 to 4 fail, depending on the run (2026-12-20,
ten runs). All the failures are known and expected for a gRPC server.

h2spec's requests aren't gRPC calls (no `content-type: application/grpc`),
so the server refuses each one as soon as its HEADERS arrive: a
trailers-only 415 (HEADERS with END_STREAM), then RST_STREAM NO_ERROR for
the rest of the request (RFC 9113 §8.1). The stream is closed from then on,
and the server ignores the frames h2spec sends on it next (RFC 9113 §5.1,
§5.4.2). Each failure reports that 415 (or its RST_STREAM NO_ERROR) where
h2spec expected something else:

| h2spec case | Expected | Fails |
| --- | --- | --- |
| Generic 2/2: WINDOW_UPDATE on a half-closed (remote) stream | a DATA frame | every run |
| Generic 2/3: PRIORITY on a half-closed (remote) stream | a DATA frame | every run |
| 5.1/8: DATA after sending RST_STREAM | STREAM_CLOSED | when the 415 comes first |
| 5.1/9: HEADERS after sending RST_STREAM | STREAM_CLOSED | when the 415 comes first |
| 6.9.1/3: stream WINDOW_UPDATEs above 2^31-1 | RST_STREAM FLOW_CONTROL_ERROR | when the 415 comes first |
| 8.1/1: a second HEADERS without END_STREAM | PROTOCOL_ERROR | when the 415 comes first |
| 8.1.2.6/2: content-length not the sum of the DATA lengths | PROTOCOL_ERROR | when the 415 comes first |

On a stream that is still open, the server does what h2spec expects:
`tests/transport/h2_conformance.rs` sends the 6.9.1/3 and 8.1.2.6 frames
on a live gRPC call and gets RST_STREAM FLOW_CONTROL_ERROR and
PROTOCOL_ERROR, with the connection still serving. grpc-go, tonic and gRPC
C++ fail the same cases. Any other failing case is a regression.

## Not covered here

- `per_rpc_creds` and the 0.7 cases need TLS and Google Cloud credentials.
- gRPC C++'s other test programs (`http2_client`, the reconnect, stress and
  observability clients, xDS) are not wired in yet.
