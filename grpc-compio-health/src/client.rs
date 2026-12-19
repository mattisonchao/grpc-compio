//! Client-side health checks on a [`HealthClient`].

use grpc_compio::Status;
use grpc_compio::client::GrpcService;

use crate::pb::HealthCheckRequest;
use crate::pb::health_check_response::ServingStatus as Wire;
use crate::pb::health_client::HealthClient;

/// A status as the server reports it: [`Wire::ServiceUnknown`] comes only
/// from `Watch`. A value this version doesn't know reads as
/// [`Wire::Unknown`].
pub type ReportedStatus = Wire;

fn reported(status: i32) -> ReportedStatus {
    Wire::try_from(status).unwrap_or(Wire::Unknown)
}

/// Checks `service` (`""` for the whole server) once. A service the server
/// doesn't know fails with `NOT_FOUND`.
pub async fn check<T: GrpcService>(
    client: &HealthClient<T>,
    service: &str,
) -> Result<ReportedStatus, Status> {
    let response = client
        .check(HealthCheckRequest {
            service: service.to_owned(),
        })
        .await?;
    Ok(reported(response.into_inner().status))
}

/// Watches `service` until the server reports it serving.
///
/// Fails with the call's status if the watch ends first (`UNIMPLEMENTED`
/// means the server doesn't support `Watch`), or with `UNAVAILABLE` if the
/// server ends the stream with OK.
pub async fn wait_until_serving<T: GrpcService>(
    client: &HealthClient<T>,
    service: &str,
) -> Result<(), Status> {
    let mut stream = client
        .watch(HealthCheckRequest {
            service: service.to_owned(),
        })
        .await?
        .into_inner();
    while let Some(response) = stream.message().await? {
        if reported(response.status) == Wire::Serving {
            return Ok(());
        }
    }
    Err(Status::unavailable("health watch ended"))
}
