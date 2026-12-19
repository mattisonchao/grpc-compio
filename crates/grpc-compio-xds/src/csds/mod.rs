//! CSDS: the client status discovery service ([gRFC A40]), which reports
//! every xDS resource a client subscribes to, its version and status, and
//! why the last version was rejected.
//!
//! ```no_run
//! use grpc_compio::transport::Server;
//! use grpc_compio_xds::bootstrap::Bootstrap;
//! use grpc_compio_xds::client::XdsClient;
//! use grpc_compio_xds::csds::CsdsServer;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = XdsClient::new(Bootstrap::from_env()?);
//! Server::builder()
//!     .add_service(CsdsServer::new([client]))
//!     .serve("[::1]:50052".parse()?)
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! [gRFC A40]: https://github.com/grpc/proposal/blob/master/A40-csds-support.md

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Request, Response, Status};

use crate::client::{ResourceDump, ResourceStatus, XdsClient};
use crate::pb::envoy::admin::v3::{ClientResourceStatus, UpdateFailureState};
use crate::pb::envoy::service::status::v3::client_config::GenericXdsConfig;
use crate::pb::envoy::service::status::v3::client_status_discovery_service_server::{
    ClientStatusDiscoveryService, ClientStatusDiscoveryServiceServer,
};
use crate::pb::envoy::service::status::v3::{
    ClientConfig, ClientStatusRequest, ClientStatusResponse,
};

/// The CSDS service over some xDS clients of this core. Add it to a server
/// (or the admin services) like any other service.
pub struct CsdsServer {
    inner: ClientStatusDiscoveryServiceServer<Csds>,
}

impl std::fmt::Debug for CsdsServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsdsServer").finish_non_exhaustive()
    }
}

impl CsdsServer {
    /// CSDS for `clients`, each reported with an empty client scope.
    pub fn new(clients: impl IntoIterator<Item = XdsClient>) -> Self {
        Self::with_scopes(clients.into_iter().map(|c| (String::new(), c)))
    }

    /// CSDS for clients named by scope (the channel target, for clients
    /// that are one per target).
    pub fn with_scopes(clients: impl IntoIterator<Item = (String, XdsClient)>) -> Self {
        CsdsServer {
            inner: ClientStatusDiscoveryServiceServer::new(Csds {
                clients: Rc::new(clients.into_iter().collect()),
            }),
        }
    }
}

impl NamedService for CsdsServer {
    const NAME: &'static str = "envoy.service.status.v3.ClientStatusDiscoveryService";
}

impl Service for CsdsServer {
    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
        self.inner.call(call)
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.inner.call_type(method)
    }
}

struct Csds {
    clients: Rc<Vec<(String, XdsClient)>>,
}

async fn status(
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

type Pending = Pin<Box<dyn Future<Output = ClientStatusResponse>>>;

/// Answers each request of a `StreamClientStatus` call in turn.
struct StatusStream {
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

impl ClientStatusDiscoveryService for Csds {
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

#[cfg(test)]
mod tests;
