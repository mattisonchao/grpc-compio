use grpc_compio::Status;

use crate::pb::envoy::admin::v3::ClientResourceStatus;
use crate::pb::envoy::service::status::v3::ClientStatusRequest;

/// One resource in a client's CSDS dump, as [`fetch_client_status`] gives
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CsdsEntry {
    /// The client's scope (its target, for clients that are one per
    /// target).
    pub client_scope: String,
    /// The resource type's URL, e.g.
    /// `type.googleapis.com/envoy.config.listener.v3.Listener`.
    pub type_url: String,
    /// The resource's name.
    pub name: String,
    /// The version the client last accepted.
    pub version: String,
    /// `REQUESTED`, `DOES_NOT_EXIST`, `ACKED`, `NACKED` or `UNKNOWN`.
    pub status: &'static str,
    /// Why the last update was rejected, if it was.
    pub nack: Option<String>,
}

/// Asks the CSDS service on `channel` (any client's, not only
/// grpc-compio's) for every resource its xDS clients subscribe to.
///
/// # Errors
///
/// The call's status when it fails.
pub async fn fetch_client_status(
    channel: grpc_compio::client::Channel,
) -> Result<Vec<CsdsEntry>, Status> {
    use crate::pb::envoy::service::status::v3::client_status_discovery_service_client::ClientStatusDiscoveryServiceClient;
    let response = ClientStatusDiscoveryServiceClient::new(channel)
        .fetch_client_status(ClientStatusRequest {
            exclude_resource_contents: true,
            ..Default::default()
        })
        .await?
        .into_inner();
    let mut out = Vec::new();
    for config in response.config {
        for g in config.generic_xds_configs {
            let status = match ClientResourceStatus::try_from(g.client_status) {
                Ok(ClientResourceStatus::Requested) => "REQUESTED",
                Ok(ClientResourceStatus::DoesNotExist) => "DOES_NOT_EXIST",
                Ok(ClientResourceStatus::Acked) => "ACKED",
                Ok(ClientResourceStatus::Nacked) => "NACKED",
                Ok(ClientResourceStatus::ReceivedError) => "RECEIVED_ERROR",
                Ok(ClientResourceStatus::Timeout) => "TIMEOUT",
                _ => "UNKNOWN",
            };
            out.push(CsdsEntry {
                client_scope: config.client_scope.clone(),
                type_url: g.type_url,
                name: g.name,
                version: g.version_info,
                status,
                nack: g.error_state.map(|e| e.details),
            });
        }
    }
    Ok(out)
}
