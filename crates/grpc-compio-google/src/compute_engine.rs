//! Compute Engine credentials.

use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, RequestInfo};
use grpc_compio::metadata::MetadataMap;
use http::Uri;

use crate::cache::TokenCache;
use crate::http::HttpClient;
use crate::rab::EmailRab;
use crate::token::{
    MetadataServer, metadata_get, metadata_server_from_env, parse_token_response, process_env,
};

/// Where the metadata server serves the default service account's token.
const TOKEN_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/token";
/// The same, for a token bound to ALTS connections.
#[cfg(feature = "alts")]
const HARD_BOUND_TOKEN_PATH: &str =
    "/computeMetadata/v1/instance/service-accounts/default/token?transport=alts";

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
    rab: Option<EmailRab>,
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
        let rab = EmailRab::create(server.clone(), client.clone(), &process_env);
        Self::with_rab(server, client, rab)
    }

    /// Credentials whose regional access boundary is `rab`, looked up
    /// with each token fetch.
    pub(crate) fn with_rab(
        server: MetadataServer,
        client: HttpClient,
        rab: Option<EmailRab>,
    ) -> Self {
        Self::with_path(server, client, rab, TOKEN_PATH)
    }

    /// Hard-bound tokens for ALTS connections, as gRPC C++'s Compute Engine
    /// credentials with `alts_hard_bound`: the token path with
    /// `?transport=alts`.
    #[cfg(feature = "alts")]
    pub(crate) fn alts_hard_bound(server: MetadataServer, client: HttpClient) -> Self {
        let rab = EmailRab::create(server.clone(), client.clone(), &process_env);
        Self::with_path(server, client, rab, HARD_BOUND_TOKEN_PATH)
    }

    fn with_path(
        server: MetadataServer,
        client: HttpClient,
        rab: Option<EmailRab>,
        path: &'static str,
    ) -> Self {
        let cache = {
            let client = client.clone();
            let rab = rab.clone();
            TokenCache::new(move || {
                let server = server.clone();
                let client = client.clone();
                if let Some(rab) = &rab {
                    rab.start();
                }
                async move {
                    let response = metadata_get(&client, &server, path).await?;
                    parse_token_response(&response.body)
                }
            })
        };
        ComputeEngineCredentials { client, cache, rab }
    }

    /// The regional access boundary, if any.
    #[cfg(test)]
    pub(crate) fn rab_for_tests(&self) -> Option<&EmailRab> {
        self.rab.as_ref()
    }

    pub(crate) async fn header(&self, service_url: &str) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        let token = self.cache.get().await?;
        if let Some(rab) = &self.rab {
            rab.apply(&token, service_url, &mut metadata);
        }
        metadata.insert("authorization", token);
        Ok(metadata)
    }
}

impl CallCredentials for ComputeEngineCredentials {
    async fn metadata(&self, info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        self.header(info.service_url()).await
    }
}
