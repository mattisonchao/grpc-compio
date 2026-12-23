---
name: xds
description: Point a grpc-compio client at an xDS control plane (Istio, Traffic Director, your own) with the xds:/// resolver from grpc-compio-xds - bootstrap, routing, cluster policies, load reporting (LRS) and CSDS. Use when servers and routes come from an xDS management server instead of DNS.
---

# xDS clients

`grpc-compio-xds` lets a channel get its servers, routes and load-balancing policy from an xDS management server, as gRPC's other implementations do (gRFCs A27, A28 and the ones they build on). Point a channel at `xds:///my-service` and the management server decides where each call goes.

Everything here is per slot and `!Send`, like the rest of grpc-compio: build one `XdsClient` per slot and share it between that slot's channels.

## The flow

```mermaid
flowchart LR
    MS[(management server)] -- ADS --> XC[XdsClient]
    XC --> CW["ConfigWatcher<br/>LDS → RDS → CDS → EDS"]
    CW -- complete config --> R[XdsResolver]
    R -- routes --> CS[config selector]
    R -- endpoints + service config --> CM
    subgraph channel
        CS -- "cluster for each call" --> CM[xds_cluster_manager]
        CM --> CDS[cds] --> P[priority] --> CI[xds_cluster_impl] --> OH[xds_override_host] --> WL[wrr_locality] --> EP["round_robin, ring_hash, ..."]
    end
    CI -. load .-> LRS[LrsClient] -- LRS --> MS
    XC -. cache .-> CSDS[CsdsService]
```

1. **`XdsClient`** keeps one ADS stream per management server: subscriptions, ACK and NACK, the cache, does-not-exist timers, reconnects.
2. **`ConfigWatcher`** follows the listener to its route configuration, the virtual host for the channel's authority, the clusters (through aggregate clusters) and their endpoints. It hands over a configuration only once every part has an answer, so the channel never mixes versions.
3. **`XdsResolver`** turns it into a channel update: every cluster's endpoints with their priority and locality, a service config of `xds_cluster_manager` over a `cds` per cluster, and the routes.
4. For each call the **config selector** picks the route (path, headers, runtime fraction), the cluster (weighted if the route splits traffic), the timeout, the retry policy and the ring hash; the **policies** pick the endpoint.

## A channel to an xDS service

```rust
use std::rc::Rc;

use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio_xds::bootstrap::Bootstrap;
use grpc_compio_xds::client::XdsClient;
use grpc_compio_xds::lb::LoadStore;
use grpc_compio_xds::lrs::LrsClient;
use grpc_compio_xds::resolver::XdsResolver;

# fn run() -> Result<(), Box<dyn std::error::Error>> {
// GRPC_XDS_BOOTSTRAP (a file) or GRPC_XDS_BOOTSTRAP_CONFIG (the JSON).
let client = XdsClient::new(Bootstrap::from_env()?);

// Calls count load here; the LRS client reports it for clusters that ask.
let loads = Rc::new(LoadStore::default());
let _lrs = LrsClient::start(&client, loads.clone());

// The resolver gives the policies its channel needs: the xDS ones, and RLS
// for routes to a route lookup plugin.
let resolver = XdsResolver::new(&client, "xds:///my-service")?.load_store(loads);
let channel = Channel::balance_with(
    Endpoint::from_static("http://my-service"),
    resolver,
    Policy::default(), // the resolver's service config picks the policies
);
# let _ = channel;
# Ok(())
# }
```

Virtual hosts are matched against the service name (`my-service`). A channel whose calls carry another authority (`Endpoint::origin`) matches by that one instead with `XdsResolver::with_authority(&client, target, "api.example.com")`, as gRPC uses the channel's default authority.

A minimal bootstrap:

```json
{
  "xds_servers": [{
    "server_uri": "xds.example.com:15010",
    "channel_creds": [{"type": "insecure"}],
    "server_features": ["xds_v3"]
  }],
  "node": {"id": "my-client", "locality": {"zone": "us-east1-b"}}
}
```

Federation (gRFC A47) adds `authorities`: `xds://authority/service` targets and `xdstp://` resource names go to that authority's servers.

To reach the management server over TLS (gRFC A65), list `tls` channel credentials. With `certificate_file` and `private_key_file` the client uses mutual TLS; without `ca_certificate_file` it trusts the default roots. The files are reread every `refresh_interval` (default `600s`) for rotations. A file that can't be read fails each watch with the reason; a server certificate that doesn't verify fails the ADS stream (`authentication handshake failed`), which watchers see as an error. Entries are taken in order: the first supported type wins.

```json
"channel_creds": [{"type": "tls", "config": {
  "ca_certificate_file": "/etc/xds/ca.pem",
  "certificate_file": "/etc/xds/client.pem",
  "private_key_file": "/etc/xds/client.key",
  "refresh_interval": "600s"
}}]
```

A `file_watcher` certificate provider can also name a SPIFFE trust bundle map (`spiffe_trust_bundle_map_file`, gRFC A87): it replaces `ca_certificate_file`, and peers are verified against the bundle of their SPIFFE ID's trust domain.

## What the control plane can configure

| xDS | What happens |
|---|---|
| Routes (RDS or inline) | Path prefix, exact path or regex, header and runtime-fraction matchers; the first match wins |
| Weighted clusters, cluster specifier plugins | Calls split by weight; a plugin (RLS) picks the cluster |
| `max_stream_duration`, `grpc_timeout_header_max` | The call's deadline is capped |
| Retry policy | Retries on the listed codes with backoff (gRFC A44) |
| Hash policies | Header or channel-id hashes for `ring_hash` (gRFC A42) |
| EDS, LOGICAL_DNS and aggregate clusters | Endpoints by priority and locality; aggregates fail over through their clusters in order |
| LB policy (`lb_policy` or `load_balancing_policy`) | round_robin, ring_hash, least_request, pick_first, weighted_round_robin, under wrr_locality |
| Circuit breaking, drop overloads | Calls over `max_requests` or in a drop category fail with UNAVAILABLE |
| Outlier detection | Failing endpoints are ejected for a while (gRFC A50) |
| `lrs_server: self` | The cluster's load is reported to the management server, with the ORCA metrics its `lrs_report_endpoint_metrics` names from the calls' trailers (gRFCs A64, A85; `GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false` sends every named metric under its own name, as before A85) |
| Fault injection (HTTPFault) | Delays and aborts per route (gRFC A33) |
| Composite filter (`ExtensionWithMatcher` around `Composite`, with `GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER=true` as in C++) | Per call, the filters a unified matcher picks by request headers run (or none, `SkipFilter`); nothing matching fails the call `UNAVAILABLE`; route overrides replace the matcher. CEL inputs are refused (gRFC A103; A106 in part). On servers too |
| GCP authentication (`GcpAuthnFilterConfig`, `gcp-authn` feature) | Calls to a cluster whose metadata has an `Audience` under the filter's name carry a GCE identity token for it, only over TLS (gRFC A83) |
| Stateful session (cookie) | Calls with the session cookie stay on their endpoint (gRFCs A55, A60) |
| `auto_host_rewrite`, from a server whose bootstrap entry lists `"trusted_xds_server"` in `server_features` | Each attempt's `:authority` is the hostname EDS gives the endpoint it picked (LOGICAL_DNS: the name and port); endpoints without one keep the channel's. A call's own `Request::set_authority` still wins, and over TLS the server's certificate must be valid for the hostname unless xDS credentials check it (gRFC A81) |

Clusters with an `UpstreamTlsContext` get TLS from the bootstrap's `certificate_providers` (gRFC A29) once the resolver is built with `XdsResolver::new(&client, target)?.xds_credentials(true)`. Without it, endpoints use the channel's own TLS or plaintext: the fallback credentials. The SNI follows gRFC A101: the endpoint's hostname (without port) with `auto_host_sni`, else the cluster's `sni`, else none; with `auto_sni_san_validation` the certificate needs a DNS SAN matching it instead of the SAN matchers. `GRPC_EXPERIMENTAL_XDS_SNI=false` ignores those fields, and `GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE=true` sends the channel's host when no SNI applies, as before.

A cluster whose transport socket is an `Http11ProxyUpstreamTransport` (gRFC A86) reaches each endpoint that has an `envoy.config.core.v3.Address` under `envoy.http11_proxy_transport_socket.proxy_address` in its EDS metadata (or its locality's) through that HTTP proxy, with `CONNECT` to the endpoint's address. This works with or without xDS credentials; an `UpstreamTlsContext` inside the wrapper is read as above. Endpoints without a proxy address connect directly. As in gRPC C++, this needs `GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT=true`; without it the wrapper is an unsupported transport socket (NACK).

A resource the client can't use is rejected as a whole: the management server gets a NACK naming the field, and the last good version stays in use.

Data errors follow gRFC A88 when `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING` is on (`true`, `yes` or `1`; off by default, as in C++): a deleted listener or cluster and an error the server reports for a resource (xRFC TP3) keep the cached resource and reach watchers as `WatchUpdate::AmbientError`, unless the bootstrap server lists `fail_on_data_errors`; `resource_timer_is_transient_error` makes the does-not-exist timer 30 s and `UNAVAILABLE`. Without the variable, a deleted listener or cluster is dropped (a `WatchUpdate::Error` with `NotFound`) unless the server lists `ignore_resource_deletion` (gRFC A53).

Losing the management server doesn't fail calls (gRFC A57). Channels and xDS servers keep the configuration they have while the client reconnects, with backoff. A stream that fails before any response is an error that watchers see, with the reason. Channels and servers that have no configuration yet fail with that error. A stream that ends after a response is normal, and the client reconnects at once. The 15 s does-not-exist timer starts only once a subscription reaches the server, so a slow connection never makes a resource look missing.

## Watching resources yourself

`XdsClient` is usable without a channel, for tools or custom resolvers:

```rust
use grpc_compio_xds::client::{WatchUpdate, XdsClient};
use grpc_compio_xds::resource::Cluster;

# async fn watch(client: XdsClient) {
let mut watch = client.watch::<Cluster>("my-cluster");
while let Some(update) = watch.next().await {
    match update {
        WatchUpdate::Resource(cluster) => println!("{:?}", cluster.lb_policy),
        // gRFC A88: stop using the resource (NotFound: it does not exist).
        WatchUpdate::Error(e) => println!("unusable ({:?}): {e}", e.code()),
        // The resource received earlier stays in use.
        WatchUpdate::AmbientError(e) => println!("still using the last version: {e}"),
        _ => {}
    }
}
# }
```

Dropping the last watch of a resource unsubscribes it.

## Seeing what the client has (CSDS)

`CsdsService` serves the client status discovery service (gRFC A40): every subscribed resource, its version, whether it was accepted, and why it was rejected. Serve it with the other admin services (gRFC A38), next to channelz:

```rust
use grpc_compio::channelz::Channelz;
use grpc_compio::server::Server;
use grpc_compio_channelz::admin::AdminServices;
use grpc_compio_xds::csds::CsdsService;

# async fn admin(client: grpc_compio_xds::client::XdsClient) -> Result<(), Box<dyn std::error::Error>> {
// Channelz and CSDS (C++ AddAdminServices): the admin services, with CSDS
// added to them. Add more with `add_service` before serving.
AdminServices::new(&Channelz::new())
    .add_service(CsdsService::new([client]).into_server())
    .add_to(Server::builder().listen("[::1]:50052".parse()?))
    .serve()
    .await?;
# Ok(())
# }
```

## Testing

The crate's tests run a fake management server as a grpc-compio server, on compio and on compio-sim. The same approach works for your code: serve `AggregatedDiscoveryService` from a test, point the bootstrap at it, and change resources as the test goes. Under the simulator, the 15 s does-not-exist timer and reconnect backoff take no real time; `XdsClient::builder` shortens them on compio.
