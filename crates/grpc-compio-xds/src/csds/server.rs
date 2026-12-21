use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response, Status};

use super::Pending;
use crate::client::{ResourceDump, ResourceStatus, XdsClient};
use crate::pb::envoy::admin::v3::{ClientResourceStatus, UpdateFailureState};
use crate::pb::envoy::service::status::v3::client_config::GenericXdsConfig;
use crate::pb::envoy::service::status::v3::client_status_discovery_service_server::{
    ClientStatusDiscoveryService, ClientStatusDiscoveryServiceServer,
};
use crate::pb::envoy::service::status::v3::{
    ClientConfig, ClientStatusRequest, ClientStatusResponse,
};

/// The CSDS service over some xDS clients of this core. Mount it with
/// [`into_server`](Self::into_server), on a server or among the admin
/// services, like any other service.
#[derive(Clone)]
pub struct CsdsService {
    clients: Rc<Vec<(String, XdsClient)>>,
}

impl std::fmt::Debug for CsdsService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsdsService").finish_non_exhaustive()
    }
}

impl CsdsService {
    /// CSDS for `clients`, each reported with an empty client scope.
    pub fn new(clients: impl IntoIterator<Item = XdsClient>) -> Self {
        Self::from_scopes(clients.into_iter().map(|c| (String::new(), c)))
    }

    /// CSDS for clients named by scope (the channel target, for clients
    /// that are one per target).
    pub fn from_scopes(clients: impl IntoIterator<Item = (String, XdsClient)>) -> Self {
        CsdsService {
            clients: Rc::new(clients.into_iter().collect()),
        }
    }

    /// Wraps this service in the generated
    /// [`ClientStatusDiscoveryServiceServer`], ready for
    /// `Server::add_service`.
    pub fn into_server(self) -> ClientStatusDiscoveryServiceServer<Self> {
        ClientStatusDiscoveryServiceServer::new(self)
    }
}

pub(super) async fn status(
    clients: &[(String, XdsClient)],
    req: &ClientStatusRequest,
) -> ClientStatusResponse {
    let mut config = Vec::new();
    for (scope, client) in clients {
        let generic_xds_configs = client
            .dump()
            .await
            .into_iter()
            .map(|d| generic(d, req.exclude_resource_contents))
            .collect();
        config.push(ClientConfig {
            node: Some(client.node_pb().clone()),
            generic_xds_configs,
            client_scope: scope.clone(),
            ..Default::default()
        });
    }
    ClientStatusResponse { config }
}

fn generic(d: ResourceDump, exclude_contents: bool) -> GenericXdsConfig {
    let type_url = d.resource_type.type_url().to_owned();
    let client_status = match d.status {
        ResourceStatus::Requested => ClientResourceStatus::Requested,
        ResourceStatus::DoesNotExist => ClientResourceStatus::DoesNotExist,
        ResourceStatus::Acked => ClientResourceStatus::Acked,
        ResourceStatus::Nacked => ClientResourceStatus::Nacked,
        ResourceStatus::ReceivedError => ClientResourceStatus::ReceivedError,
        ResourceStatus::Timeout => ClientResourceStatus::Timeout,
    };
    GenericXdsConfig {
        xds_config: d
            .raw
            .filter(|_| !exclude_contents)
            .map(|value| prost_types::Any {
                type_url: type_url.clone(),
                value,
            }),
        type_url,
        name: d.name,
        version_info: d.version,
        client_status: client_status as i32,
        error_state: d.nack.map(|(details, version_info)| UpdateFailureState {
            details,
            version_info,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The response stream of a `StreamClientStatus` call: answers each
/// request in turn.
pub struct StatusStream {
    requests: Streaming<ClientStatusRequest>,
    clients: Rc<Vec<(String, XdsClient)>>,
    pending: Option<Pending>,
}

impl Stream for StatusStream {
    type Item = Result<ClientStatusResponse, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(p) = &mut this.pending {
                let resp = std::task::ready!(p.as_mut().poll(cx));
                this.pending = None;
                return Poll::Ready(Some(Ok(resp)));
            }
            match std::task::ready!(Pin::new(&mut this.requests).poll_next(cx)) {
                Some(Ok(req)) => {
                    let clients = this.clients.clone();
                    this.pending = Some(Box::pin(async move { status(&clients, &req).await }));
                }
                Some(Err(status)) => return Poll::Ready(Some(Err(status))),
                None => return Poll::Ready(None),
            }
        }
    }
}

impl ClientStatusDiscoveryService for CsdsService {
    type StreamClientStatusStream = StatusStream;

    async fn stream_client_status(
        &self,
        request: Request<Streaming<ClientStatusRequest>>,
    ) -> Result<Response<StatusStream>, Status> {
        Ok(Response::new(StatusStream {
            requests: request.into_inner(),
            clients: self.clients.clone(),
            pending: None,
        }))
    }

    async fn fetch_client_status(
        &self,
        request: Request<ClientStatusRequest>,
    ) -> Result<Response<ClientStatusResponse>, Status> {
        Ok(Response::new(
            status(&self.clients, request.get_ref()).await,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resource::ResourceType;

    /// gRFC A88's error states reach CSDS as RECEIVED_ERROR and TIMEOUT,
    /// with the error's details.
    #[test]
    fn error_states_map_to_their_csds_status() {
        for (status, expected) in [
            (
                ResourceStatus::ReceivedError,
                ClientResourceStatus::ReceivedError,
            ),
            (ResourceStatus::Timeout, ClientResourceStatus::Timeout),
        ] {
            let dump = ResourceDump {
                resource_type: ResourceType::Cluster,
                name: "c".into(),
                version: String::new(),
                status,
                raw: None,
                nack: Some(("why".into(), "2".into())),
            };
            let g = generic(dump, false);
            assert_eq!(g.client_status, expected as i32);
            let failure = g.error_state.expect("the error");
            assert_eq!((&*failure.details, &*failure.version_info), ("why", "2"));
            assert!(g.xds_config.is_none());
        }
    }
}
