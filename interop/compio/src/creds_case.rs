//! `per_call_creds`: grpc-compio's stand-in for `per_rpc_creds`, which
//! needs Google credentials. It checks per-call credentials against any
//! interop server:
//!
//! 1. A bearer token, which requires transport security, refuses a
//!    plaintext channel: the call fails `UNAUTHENTICATED` before it is sent.
//! 2. With insecure tokens allowed, a plugin credential puts the call's
//!    service URL in `x-grpc-test-echo-initial`, which interop servers echo:
//!    the echo must be exactly the URL the plugin saw, so the credential's
//!    metadata reached the server on this call.
//! 3. A server that reports the bearer token as `username` (grpc-compio's,
//!    when `fill_username` is set) must report this one.

use grpc_compio::client::Endpoint;
use grpc_compio::credentials::{BearerToken, CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Code, Status};

use crate::pb::SimpleRequest;
use crate::pb::test_service_client::TestServiceClient;

/// The token sent.
pub const TOKEN: &str = "grpc-compio-interop-token";

const ECHO_INITIAL: &str = "x-grpc-test-echo-initial";

/// Plugin credentials adding the call's service URL as echo metadata.
#[derive(Clone)]
struct EchoServiceUrl;

impl CallCredentials for EchoServiceUrl {
    async fn metadata(&self, info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        let value = info
            .service_url()
            .parse()
            .map_err(|_| Status::internal("service URL is not a header value"))?;
        metadata.insert(ECHO_INITIAL, value);
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

/// Runs the case against `endpoint` (plaintext), reached as `authority`.
pub async fn run(endpoint: Endpoint, authority: &str) -> Result<(), String> {
    let request = || SimpleRequest {
        response_size: 10,
        fill_username: true,
        ..Default::default()
    };

    let token = BearerToken::new(TOKEN).map_err(|e| e.to_string())?;
    let strict = TestServiceClient::new(endpoint.clone().call_credentials(token).connect_lazy());
    match strict.unary_call(request()).await {
        Err(status) if status.code() == Code::Unauthenticated => {}
        other => {
            return Err(format!(
                "a bearer token over plaintext: got {other:?}, want UNAUTHENTICATED"
            ));
        }
    }

    let token = BearerToken::new(TOKEN)
        .map_err(|e| e.to_string())?
        .allow_insecure(true);
    let channel = endpoint
        .call_credentials(token)
        .call_credentials(EchoServiceUrl)
        .connect_lazy();
    let response = TestServiceClient::new(channel)
        .unary_call(request())
        .await
        .map_err(|s| format!("call with credentials failed: {s:?}"))?;
    let want = format!("https://{authority}/grpc.testing.TestService");
    let echoed = response
        .metadata()
        .get(ECHO_INITIAL)
        .and_then(|v| v.to_str().ok());
    if echoed != Some(want.as_str()) {
        return Err(format!("echoed service URL {echoed:?}, want {want:?}"));
    }
    let username = &response.get_ref().username;
    if !username.is_empty() && username != TOKEN {
        return Err(format!(
            "server reports username {username:?}, want {TOKEN:?}"
        ));
    }
    Ok(())
}
