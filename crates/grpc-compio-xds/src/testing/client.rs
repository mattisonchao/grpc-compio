//! Clients of the fake management server, with the test timeouts.

#[allow(clippy::wildcard_imports)]
use super::*;

/// A client of the management server at `addr`, with the test timeouts.
pub(crate) fn client_builder(addr: SocketAddr) -> XdsClientBuilder {
    client_builder_with_features(addr, &[])
}

/// [`client_builder`] with a bootstrap that lists `features` for the server.
pub(crate) fn client_builder_with_features(
    addr: SocketAddr,
    features: &[&str],
) -> XdsClientBuilder {
    let features = serde_json::to_string(features).expect("strings");
    let bootstrap = Bootstrap::from_json(&format!(
        r#"{{
            "xds_servers": [{{"server_uri": "{addr}", "channel_creds": [{{"type": "insecure"}}],
                              "server_features": {features}}}],
            "node": {{"id": "test-node", "metadata": {{"k": "v"}}}},
            "authorities": {{"known": {{}}}}
        }}"#
    ))
    .unwrap();
    XdsClient::builder(bootstrap)
        .does_not_exist_timeout(DNE)
        .initial_reconnect_backoff(Duration::from_millis(50))
        // Every guarded feature on; tests of a guard being off build
        // their own context.
        .experiments(crate::resource::experiments::Experiments::all())
}
