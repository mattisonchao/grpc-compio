//! grpc-compio's side of the health and reflection interop
//! (scripts/interop/introspect.sh): checks another implementation's server,
//! which serves `grpc.testing.TestService`, the health service with that
//! service `SERVING` (or `NOT_SERVING`, for `client_health_not_serving`), and
//! reflection v1 and v1alpha.
//!
//! ```text
//! interop-introspect --server_port=10000 --test_case=health_check
//! ```
//!
//! Cases: `health_check`, `health_watch`, `health_list`, `reflection_v1`,
//! `reflection_v1alpha`, `client_health_serving`, `client_health_not_serving`.

use std::time::Duration;

use futures_channel::mpsc;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::{Code, Request, Status};
use grpc_compio_health::HealthClient;
use grpc_compio_health::pb::health_check_response::ServingStatus;
use grpc_compio_health::pb::{HealthCheckRequest, HealthListRequest};
use grpc_compio_interop::Flags;
use grpc_compio_interop::pb::Empty;
use grpc_compio_interop::pb::test_service_client::TestServiceClient;
use prost::Message;

const TEST_SERVICE: &str = "grpc.testing.TestService";

/// The parts of `google.protobuf.FileDescriptorProto` the checks read;
/// prost skips the rest.
#[derive(Clone, PartialEq, Message)]
struct FileDescriptor {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    package: String,
    #[prost(string, repeated, tag = "3")]
    dependency: Vec<String>,
    #[prost(message, repeated, tag = "6")]
    service: Vec<ServiceDescriptor>,
}

#[derive(Clone, PartialEq, Message)]
struct ServiceDescriptor {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "2")]
    method: Vec<MethodDescriptor>,
}

#[derive(Clone, PartialEq, Message)]
struct MethodDescriptor {
    #[prost(string, tag = "1")]
    name: String,
}

type Result<T> = std::result::Result<T, String>;

fn channel(host: &str, port: u16) -> Result<Endpoint> {
    Endpoint::from_shared(format!("http://{host}:{port}")).map_err(|e| e.to_string())
}

async fn health_check(endpoint: Endpoint) -> Result<()> {
    let client = HealthClient::new(endpoint.connect_lazy());
    for name in ["", TEST_SERVICE] {
        let status = grpc_compio_health::client::check(&client, name)
            .await
            .map_err(|e| format!("Check({name:?}): {e}"))?;
        if status != ServingStatus::Serving {
            return Err(format!("Check({name:?}) = {status:?}, want SERVING"));
        }
    }
    match grpc_compio_health::client::check(&client, "no.such.Service").await {
        Err(e) if e.code() == Code::NotFound => Ok(()),
        other => Err(format!(
            "Check of an unknown service: {other:?}, want NOT_FOUND"
        )),
    }
}

async fn health_watch(endpoint: Endpoint) -> Result<()> {
    let client = HealthClient::new(endpoint.connect_lazy());
    for (name, want) in [
        (TEST_SERVICE, ServingStatus::Serving),
        // An unknown service is SERVICE_UNKNOWN, and the stream stays open.
        ("no.such.Service", ServingStatus::ServiceUnknown),
    ] {
        let request = HealthCheckRequest {
            service: name.to_owned(),
        };
        let mut stream = client
            .watch(request)
            .await
            .map_err(|e| format!("Watch({name:?}): {e}"))?
            .into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| format!("Watch({name:?}): {e}"))?
            .ok_or_else(|| format!("Watch({name:?}) ended without a status"))?;
        if first.status != want as i32 {
            return Err(format!(
                "Watch({name:?}) first = {:?}, want {want:?}",
                ServingStatus::try_from(first.status)
            ));
        }
    }
    Ok(())
}

async fn health_list(endpoint: Endpoint) -> Result<()> {
    let client = HealthClient::new(endpoint.connect_lazy());
    let list = client
        .list(HealthListRequest {})
        .await
        .map_err(|e| format!("List: {e}"))?
        .into_inner();
    match list.statuses.get(TEST_SERVICE) {
        Some(s) if s.status == ServingStatus::Serving as i32 => Ok(()),
        _ => Err(format!(
            "List = {:?}, want {TEST_SERVICE} SERVING",
            list.statuses
        )),
    }
}

/// Lists the services, then fetches the file that defines the test service
/// and each file it imports, on one reflection stream.
macro_rules! reflection_case {
    ($name:ident, $pb:path) => {
        async fn $name(endpoint: Endpoint) -> Result<()> {
            use pb::server_reflection_client::ServerReflectionClient;
            use pb::server_reflection_request::MessageRequest;
            use pb::server_reflection_response::MessageResponse;
            use $pb as pb;

            let client = ServerReflectionClient::new(endpoint.connect_lazy());
            let (send, requests) = mpsc::unbounded::<pb::ServerReflectionRequest>();
            let ask = |request: MessageRequest| {
                send.unbounded_send(pb::ServerReflectionRequest {
                    host: String::new(),
                    message_request: Some(request),
                })
                .map_err(|e| e.to_string())
            };
            // The first request goes out with the call.
            ask(MessageRequest::ListServices(String::new()))?;
            let mut answers = client
                .server_reflection_info(requests)
                .await
                .map_err(|e| format!("open the stream: {e}"))?
                .into_inner();
            let mut next = async || -> Result<MessageResponse> {
                let answer = answers
                    .message()
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or("the stream ended")?;
                match answer.message_response {
                    Some(MessageResponse::ErrorResponse(e)) => Err(format!(
                        "error {} ({:?}): {}",
                        e.error_code,
                        Code::from(e.error_code),
                        e.error_message
                    )),
                    Some(other) => Ok(other),
                    None => Err("an empty answer".to_owned()),
                }
            };
            let services = match next().await? {
                MessageResponse::ListServicesResponse(list) => {
                    list.service.into_iter().map(|s| s.name).collect::<Vec<_>>()
                }
                other => return Err(format!("list services: {other:?}")),
            };
            for want in [TEST_SERVICE, "grpc.health.v1.Health"] {
                if !services.iter().any(|s| s == want) {
                    return Err(format!("list services = {services:?}, missing {want}"));
                }
            }
            ask(MessageRequest::FileContainingSymbol(
                TEST_SERVICE.to_owned(),
            ))?;
            let files = match next().await? {
                MessageResponse::FileDescriptorResponse(files) => files.file_descriptor_proto,
                other => return Err(format!("file containing {TEST_SERVICE}: {other:?}")),
            };
            let mut seen = Vec::new();
            let mut deps = Vec::new();
            let mut defines = false;
            for raw in files {
                let file = FileDescriptor::decode(raw.as_slice()).map_err(|e| e.to_string())?;
                defines |= file.service.iter().any(|s| {
                    format!("{}.{}", file.package, s.name) == TEST_SERVICE
                        && s.method.iter().any(|m| m.name == "UnaryCall")
                });
                deps.extend(file.dependency);
                seen.push(file.name);
            }
            if !defines {
                return Err(format!("no file defines {TEST_SERVICE}.UnaryCall"));
            }
            for dep in deps.into_iter().filter(|d| !seen.contains(d)) {
                ask(MessageRequest::FileByFilename(dep.clone()))?;
                next().await.map_err(|e| format!("file {dep}: {e}"))?;
            }
            ask(MessageRequest::FileContainingSymbol(
                "no.such.Symbol".to_owned(),
            ))?;
            match next().await {
                Err(e) if e.contains("NotFound") => Ok(()),
                other => Err(format!("unknown symbol: {other:?}, want NOT_FOUND")),
            }
        }
    };
}

reflection_case!(reflection_v1, grpc_compio_reflection::pb::v1);
reflection_case!(reflection_v1alpha, grpc_compio_reflection::pb::v1alpha);

/// grpc-compio's client-side health checking (gRFC A17) against the server:
/// a balanced channel checking the test service sends a call to a server
/// that reports it SERVING, and fails one to a server that doesn't.
async fn client_health(endpoint: Endpoint, serving: bool) -> Result<()> {
    let endpoint = endpoint.health_check_service(Some(TEST_SERVICE));
    let client = TestServiceClient::new(Channel::balance_list([endpoint]));
    let mut request = Request::new(Empty {});
    request.set_timeout(Duration::from_secs(3));
    let result: std::result::Result<_, Status> = client.empty_call(request).await;
    match (serving, result) {
        (true, Ok(_)) => Ok(()),
        (true, Err(e)) => Err(format!("a call to a healthy server failed: {e}")),
        (false, Err(e)) if matches!(e.code(), Code::Unavailable | Code::DeadlineExceeded) => Ok(()),
        (false, other) => Err(format!(
            "a call to an unhealthy server: {other:?}, want UNAVAILABLE"
        )),
    }
}

#[compio::main]
async fn main() {
    let flags = match Flags::from_env() {
        Ok(flags) => flags,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let host = flags.str("server_host", "localhost").to_owned();
    let port: u16 = flags.num("server_port", 10000).unwrap_or(10000);
    let case = flags.str("test_case", "").to_owned();
    let endpoint = match channel(&host, port) {
        Ok(endpoint) => endpoint,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let result = match case.as_str() {
        "health_check" => health_check(endpoint).await,
        "health_watch" => health_watch(endpoint).await,
        "health_list" => health_list(endpoint).await,
        "reflection_v1" => reflection_v1(endpoint).await,
        "reflection_v1alpha" => reflection_v1alpha(endpoint).await,
        "client_health_serving" => client_health(endpoint, true).await,
        "client_health_not_serving" => client_health(endpoint, false).await,
        other => Err(format!("unknown --test_case {other:?}")),
    };
    match result {
        Ok(()) => println!("{case}: passed"),
        Err(e) => {
            eprintln!("{case}: FAILED: {e}");
            std::process::exit(1);
        }
    }
}
