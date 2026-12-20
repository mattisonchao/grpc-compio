//! The reflection service, for grpcurl and grpc_cli.
//!
//! | tonic-reflection | grpc-compio-reflection |
//! |---|---|
//! | `tonic_build::configure().file_descriptor_set_path(..)` | `grpc_compio_build::configure().file_descriptor_set_path(..)` (see `build.rs`) |
//! | `tonic::include_file_descriptor_set!("echo_descriptor")` | `include_bytes!(concat!(env!("OUT_DIR"), "/echo_descriptor.bin"))` (see `pb.rs`) |
//! | `Builder::configure().register_encoded_file_descriptor_set(..).build_v1()?` | the same; or `.build()?` once for both versions, `Send + Sync`, shared by every core |

use futures_util::stream;
use grpc_compio::Request;
use grpc_compio::client::Endpoint;
use grpc_compio::server::Server;
use grpc_compio_reflection::pb::v1::ServerReflectionRequest;
use grpc_compio_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
use grpc_compio_reflection::pb::v1::server_reflection_request::MessageRequest;
use grpc_compio_reflection::pb::v1::server_reflection_response::MessageResponse;
use grpc_compio_reflection::server::Builder;

use crate::echo::EchoService;
use crate::pb::FILE_DESCRIPTOR_SET;
use crate::pb::echo_server::EchoServer;
use crate::serve::with_server;

/// Serves reflection next to the echo service and lists the services, as
/// `grpcurl -plaintext <addr> list` does.
///
/// # Errors
///
/// If the descriptor set doesn't parse, or the call fails.
pub async fn run() -> crate::Result {
    let reflection = Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build()?;
    let router = Server::builder()
        .add_service(reflection.v1())
        .add_service(reflection.v1alpha())
        .add_service(EchoServer::new(EchoService::default()));

    let mut services = with_server(router, |addr| async move {
        let client = ServerReflectionClient::new(
            Endpoint::from_shared(format!("http://{addr}"))?.connect_lazy(),
        );
        let ask = ServerReflectionRequest {
            host: String::new(),
            message_request: Some(MessageRequest::ListServices(String::new())),
        };
        let mut answers = client
            .server_reflection_info(Request::new(stream::iter([ask])))
            .await?
            .into_inner();
        let answer = answers.message().await?.ok_or("no answer")?;
        match answer.message_response {
            Some(MessageResponse::ListServicesResponse(list)) => {
                crate::Result::Ok(list.service.into_iter().map(|s| s.name).collect::<Vec<_>>())
            }
            other => Err(format!("wanted a service list, got {other:?}").into()),
        }
    })
    .await??;
    services.sort();
    assert_eq!(
        services,
        ["echo.Echo", "grpc.reflection.v1.ServerReflection"]
    );
    Ok(())
}
