//! Generates the envoy, xds and udpa messages and the ADS client and server
//! from the vendored protos. The generated code stays private to the crate.

fn main() -> std::io::Result<()> {
    let protos = [
        "envoy/service/discovery/v3/ads.proto",
        "envoy/config/listener/v3/listener.proto",
        "envoy/extensions/filters/network/http_connection_manager/v3/http_connection_manager.proto",
        "envoy/config/route/v3/route.proto",
        "envoy/config/cluster/v3/cluster.proto",
        "envoy/config/endpoint/v3/endpoint.proto",
        "envoy/extensions/clusters/aggregate/v3/cluster.proto",
        "envoy/extensions/filters/http/router/v3/router.proto",
        "envoy/extensions/transport_sockets/tls/v3/tls.proto",
        "envoy/extensions/transport_sockets/http_11_proxy/v3/upstream_http_11_connect.proto",
        "envoy/extensions/grpc_service/channel_credentials/google_default/v3/google_default_credentials.proto",
        "envoy/extensions/grpc_service/channel_credentials/insecure/v3/insecure_credentials.proto",
        "envoy/extensions/grpc_service/channel_credentials/tls/v3/tls_credentials.proto",
        "envoy/extensions/grpc_service/channel_credentials/xds/v3/xds_credentials.proto",
        "envoy/extensions/grpc_service/call_credentials/access_token/v3/access_token_credentials.proto",
        "envoy/extensions/load_balancing_policies/round_robin/v3/round_robin.proto",
        "envoy/extensions/load_balancing_policies/ring_hash/v3/ring_hash.proto",
        "envoy/extensions/load_balancing_policies/least_request/v3/least_request.proto",
        "envoy/extensions/load_balancing_policies/wrr_locality/v3/wrr_locality.proto",
        "envoy/extensions/load_balancing_policies/pick_first/v3/pick_first.proto",
        "envoy/extensions/load_balancing_policies/client_side_weighted_round_robin/v3/client_side_weighted_round_robin.proto",
        "xds/type/v3/typed_struct.proto",
        "udpa/type/v1/typed_struct.proto",
        "envoy/service/status/v3/csds.proto",
        "envoy/service/load_stats/v3/lrs.proto",
        "envoy/extensions/filters/http/fault/v3/fault.proto",
        "envoy/extensions/filters/http/rbac/v3/rbac.proto",
        "envoy/extensions/filters/http/gcp_authn/v3/gcp_authn.proto",
        "envoy/extensions/common/matching/v3/extension_matcher.proto",
        "envoy/extensions/filters/http/composite/v3/composite.proto",
        "envoy/extensions/filters/common/matcher/action/v3/skip_action.proto",
        "envoy/type/matcher/v3/http_inputs.proto",
        "envoy/extensions/filters/http/stateful_session/v3/stateful_session.proto",
        "envoy/extensions/http/stateful_session/cookie/v3/cookie.proto",
        "grpc/lookup/v1/rls_config.proto",
        "google/rpc/status.proto",
    ];
    // The protos' comments are not valid rustdoc (some would even run as
    // doctests), so the generated code carries none.
    let mut config = prost_build::Config::new();
    config.disable_comments(["."]);
    grpc_compio_build::configure()
        .disable_comments(["."])
        .include_file("_includes.rs")
        .compile_with_config(config, &protos, &["proto"])
}
