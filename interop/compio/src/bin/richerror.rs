//! grpc-compio's side of the rich error details interop
//! (scripts/interop/richerror.sh), with grpc-compio-types. The peer
//! (interop/go/richerror) has the same two modes and the same details.
//!
//! ```text
//! interop-richerror --mode=server --port=10000
//! interop-richerror --mode=client --server_port=10000 --test_case=rich_error
//! ```
//!
//! The server fails `/grpc.testing.RichError/Fail` with `INVALID_ARGUMENT`
//! and one detail of each standard type, then a detail of a type neither side
//! knows, and `/grpc.testing.RichError/Plain` with `NOT_FOUND` and no details.
//! The client's cases, `rich_error` and `no_details`, call them and check
//! every detail.

use std::net::SocketAddr;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Server, Service};
use grpc_compio::{Code, Request, Status};
use grpc_compio_interop::Flags;
use grpc_compio_types::pb::{self, bad_request, help, precondition_failure, quota_failure};
use grpc_compio_types::{ErrorDetail, StatusExt};

const FAIL: &str = "/grpc.testing.RichError/Fail";
const PLAIN: &str = "/grpc.testing.RichError/Plain";
const MESSAGE: &str = "rich error details";

/// The details `Fail` answers with, in order. The peer has the same list.
fn expected() -> Vec<ErrorDetail> {
    vec![
        pb::RetryInfo {
            retry_delay: Some(prost_types::Duration {
                seconds: 3,
                nanos: 5,
            }),
        }
        .into(),
        pb::DebugInfo {
            stack_entries: vec!["frame one".into(), "frame two".into()],
            detail: "debug detail".into(),
        }
        .into(),
        pb::QuotaFailure {
            violations: vec![quota_failure::Violation {
                subject: "clientip:10.0.0.1".into(),
                description: "daily limit".into(),
                ..Default::default()
            }],
        }
        .into(),
        pb::ErrorInfo {
            reason: "API_DISABLED".into(),
            domain: "example.com".into(),
            metadata: [("service".to_owned(), "echo".to_owned())].into(),
        }
        .into(),
        pb::PreconditionFailure {
            violations: vec![precondition_failure::Violation {
                r#type: "TOS".into(),
                subject: "example.com".into(),
                description: "terms not accepted".into(),
            }],
        }
        .into(),
        pb::BadRequest {
            field_violations: vec![bad_request::FieldViolation {
                field: "email".into(),
                description: "not an address".into(),
                ..Default::default()
            }],
        }
        .into(),
        pb::RequestInfo {
            request_id: "req-1".into(),
            serving_data: "trace-1".into(),
        }
        .into(),
        pb::ResourceInfo {
            resource_type: "bucket".into(),
            resource_name: "b1".into(),
            owner: "project:p".into(),
            description: "gone".into(),
        }
        .into(),
        pb::Help {
            links: vec![help::Link {
                description: "docs".into(),
                url: "https://example.com/docs".into(),
            }],
        }
        .into(),
        pb::LocalizedMessage {
            locale: "en-US".into(),
            message: "Try again later.".into(),
        }
        .into(),
        ErrorDetail::Unknown(prost_types::Any {
            type_url: "type.googleapis.com/richerror.Custom".into(),
            value: vec![1, 2, 3],
        }),
    ]
}

struct RichError;

impl Service for RichError {
    async fn call(&self, call: Call) -> Status {
        match call.path() {
            FAIL => Status::with_error_details_vec(Code::InvalidArgument, MESSAGE, expected()),
            PLAIN => Status::not_found("no details"),
            other => Status::unimplemented(format!("no method {other}")),
        }
    }
}

async fn fail_with(port: u16, path: &str) -> Result<Status, String> {
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .map_err(|e| e.to_string())?
        .connect_lazy();
    match Client::new(channel)
        .unary(Request::new(()), path, ProstCodec::<(), ()>::default())
        .await
    {
        Ok(_) => Err(format!("{path} succeeded; want an error")),
        Err(status) => Ok(status),
    }
}

async fn rich_error(port: u16) -> Result<(), String> {
    let status = fail_with(port, FAIL).await?;
    if status.code() != Code::InvalidArgument || status.message() != MESSAGE {
        return Err(format!("got {status:?}"));
    }
    let details = status
        .check_error_details_vec()
        .map_err(|e| format!("details: {e}"))?;
    let want = expected();
    if details != want {
        return Err(format!("details\n got {details:?}\nwant {want:?}"));
    }
    // The google.rpc.Status's code and message match the status's.
    let rpc =
        <pb::Status as prost::Message>::decode(status.details()).map_err(|e| e.to_string())?;
    if rpc.code != Code::InvalidArgument as i32 || rpc.message != MESSAGE {
        return Err(format!("google.rpc.Status {} {:?}", rpc.code, rpc.message));
    }
    Ok(())
}

async fn no_details(port: u16) -> Result<(), String> {
    let status = fail_with(port, PLAIN).await?;
    if status.code() != Code::NotFound {
        return Err(format!("got {status:?}"));
    }
    let details = status
        .check_error_details()
        .map_err(|e| format!("details: {e}"))?;
    if !details.is_empty() {
        return Err(format!("details {details:?}; want none"));
    }
    Ok(())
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
    if flags.str("mode", "client") == "server" {
        let port: u16 = flags.num("port", 10000).unwrap_or(10000);
        let addr = SocketAddr::from(([0, 0, 0, 0], port));
        println!("richerror server on {addr}");
        if let Err(e) = Server::builder()
            .listen(addr)
            .fallback(RichError)
            .serve()
            .await
        {
            eprintln!("server: {e}");
            std::process::exit(1);
        }
        return;
    }
    let port: u16 = flags.num("server_port", 10000).unwrap_or(10000);
    let case = flags.str("test_case", "").to_owned();
    let result = match case.as_str() {
        "rich_error" => rich_error(port).await,
        "no_details" => no_details(port).await,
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
