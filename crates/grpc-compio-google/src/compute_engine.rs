//! Compute Engine credentials.

use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, RequestInfo};
use grpc_compio::metadata::MetadataMap;
use http::Uri;

use crate::cache::TokenCache;
use crate::http::HttpClient;
use crate::token::{
    MetadataServer, metadata_get, metadata_server_from_env, parse_token_response, process_env,
};

/// Where the metadata server serves the default service account's token.
const TOKEN_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/token";

/// The access token of the VM's default service account, from the GCE
/// metadata server: gRPC C++'s `GoogleComputeEngineCredentials`.
///
/// Sends `authorization: Bearer <token>`, only over a secure connection.
/// Clones share one token cache, across cores.
///
/// ```
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_google::ComputeEngineCredentials;
///
/// let endpoint = Endpoint::from_static("https://pubsub.googleapis.com")
///     .call_credentials(ComputeEngineCredentials::new());
/// ```
#[derive(Debug, Clone)]
pub struct ComputeEngineCredentials {
    client: HttpClient,
    cache: TokenCache,
}

impl Default for ComputeEngineCredentials {
    fn default() -> Self {
        Self::new()
    }
}

impl ComputeEngineCredentials {
    /// Credentials from the metadata server at `http://metadata.google.internal.`,
    /// or the `host[:port]` that `GCE_METADATA_HOST` names.
    pub fn new() -> Self {
        Self::with(
            metadata_server_from_env(&process_env),
            HttpClient::default(),
        )
    }

    /// Uses the metadata server at `uri` instead, for tests and proxies.
    pub fn metadata_server(self, uri: Uri) -> Self {
        Self::with(Ok(uri), self.client)
    }

    pub(crate) fn with(server: MetadataServer, client: HttpClient) -> Self {
        let cache = {
            let client = client.clone();
            TokenCache::new(move || {
                let server = server.clone();
                let client = client.clone();
                async move {
                    let response = metadata_get(&client, &server, TOKEN_PATH).await?;
                    parse_token_response(&response.body)
                }
            })
        };
        ComputeEngineCredentials { client, cache }
    }

    pub(crate) async fn header(&self) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", self.cache.get().await?);
        Ok(metadata)
    }
}

impl CallCredentials for ComputeEngineCredentials {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        self.header().await
    }
}
