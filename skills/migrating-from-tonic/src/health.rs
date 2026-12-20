//! The health service, with a status changed while it serves.
//!
//! | tonic-health | grpc-compio-health |
//! |---|---|
//! | `let (reporter, service) = tonic_health::server::health_reporter();` | `let reporter = HealthReporter::new();` and, on each core, `reporter.service().into_server()` |
//! | `reporter.set_serving::<EchoServer<S>>().await` | `reporter.set_serving::<EchoServer<S>>()` (not async; the reporter is `Send + Sync`, for any thread) |
//! | `reporter.set_not_serving::<..>().await`, `set_service_status(name, status).await` | the same, not async |
//! | `Check`, `Watch` | the same, plus `List`; and client-side health checks (gRFC A17) |

use grpc_compio::client::Endpoint;
use grpc_compio::server::Server;
use grpc_compio_health::client::check;
use grpc_compio_health::pb::health_check_response::ServingStatus as Reported;
use grpc_compio_health::pb::health_client::HealthClient;
use grpc_compio_health::{HealthReporter, ServingStatus};

use crate::echo::EchoService;
use crate::pb::echo_server::EchoServer;
use crate::serve::with_server;

/// The name health checks ask about: the service's `NamedService::NAME`.
const ECHO: &str = "echo.Echo";

/// Serves health next to the echo service, and flips the echo service's
/// status while a client checks it.
///
/// # Errors
///
/// If a check fails or answers something else.
pub async fn run() -> crate::Result {
    let reporter = HealthReporter::new();
    reporter.set_service_status(ECHO, ServingStatus::NotServing);

    let router = Server::builder()
        .add_service(reporter.service().into_server())
        .add_service(EchoServer::new(EchoService::default()));

    with_server(router, |addr| async move {
        let client =
            HealthClient::new(Endpoint::from_shared(format!("http://{addr}"))?.connect_lazy());
        // "" is the whole server, SERVING from the start.
        assert_eq!(check(&client, "").await?, Reported::Serving);
        assert_eq!(check(&client, ECHO).await?, Reported::NotServing);

        // Typically from the code that knows, on any thread.
        reporter.set_serving::<EchoServer<EchoService>>();
        assert_eq!(check(&client, ECHO).await?, Reported::Serving);

        // While shutting down: everything NOT_SERVING.
        reporter.shutdown();
        assert_eq!(check(&client, "").await?, Reported::NotServing);
        crate::Result::Ok(())
    })
    .await?
}
