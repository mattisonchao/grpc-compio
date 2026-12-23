//! GCE identity tokens: the token fetcher of gRFC A83.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use http::Uri;
use serde_json::Value;

use crate::cache::{FetchResult, Token, TokenCache};
use crate::http::{HttpClient, query_encode};
use crate::token::{MetadataServer, metadata_get, metadata_server_from_env, process_env};

/// Where the metadata server serves identity tokens.
const IDENTITY_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/identity";

/// An identity token (an OpenID Connect JWT) of the VM's default service
/// account for one audience, from the GCE metadata server: gRPC C++'s
/// `GcpServiceAccountIdentityCallCredentials`, which xDS's GCP
/// authentication filter (gRFC A83) uses.
///
/// Sends `authorization: Bearer <token>`, only over a secure connection.
/// The token's expiry is its JWT `exp` claim. Clones share one token cache,
/// across slots.
///
/// ```
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_google::IdentityTokenCredentials;
///
/// let endpoint = Endpoint::from_static("https://my-service.run.app")
///     .call_credentials(IdentityTokenCredentials::new("https://my-service.run.app"));
/// ```
#[derive(Debug, Clone)]
pub struct IdentityTokenCredentials {
    audience: String,
    client: HttpClient,
    cache: TokenCache,
}

impl IdentityTokenCredentials {
    /// Identity tokens for `audience`, from the metadata server at
    /// `http://metadata.google.internal.`, or the `host[:port]` that
    /// `GCE_METADATA_HOST` names.
    pub fn new(audience: impl Into<String>) -> Self {
        Self::with(
            audience.into(),
            metadata_server_from_env(&process_env),
            HttpClient::default(),
        )
    }

    /// Uses the metadata server at `uri` instead, for tests and proxies.
    pub fn metadata_server(self, uri: Uri) -> Self {
        Self::with(self.audience, Ok(uri), self.client)
    }

    /// The audience the tokens are for.
    pub fn audience(&self) -> &str {
        &self.audience
    }

    pub(crate) fn with(audience: String, server: MetadataServer, client: HttpClient) -> Self {
        let cache = {
            let path = format!("{IDENTITY_PATH}?audience={}", query_encode(&audience));
            let client = client.clone();
            TokenCache::new(move || {
                let path = path.clone();
                let server = server.clone();
                let client = client.clone();
                async move {
                    let response = metadata_get(&client, &server, &path).await?;
                    let jwt = String::from_utf8(response.body)
                        .map_err(|_| "the identity token is not UTF-8".to_owned())?;
                    identity_token(jwt.trim(), SystemTime::now())
                }
            })
        };
        IdentityTokenCredentials {
            audience,
            client,
            cache,
        }
    }

    pub(crate) async fn header(&self) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", self.cache.get().await?);
        Ok(metadata)
    }
}

impl CallCredentials for IdentityTokenCredentials {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.header().await
    }
}

/// The token for `jwt`, valid until its `exp` claim; `now` is the wall clock.
pub(crate) fn identity_token(jwt: &str, now: SystemTime) -> FetchResult {
    let invalid = |why: &str| format!("invalid identity token: {why}");
    let mut parts = jwt.split('.');
    let (Some(_), Some(payload), Some(_), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid("not a JWT"));
    };
    let payload = URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .map_err(|_| invalid("the payload is not base64url"))?;
    let claims: Value =
        serde_json::from_slice(&payload).map_err(|_| invalid("the payload is not JSON"))?;
    let exp = claims
        .get("exp")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("no exp claim"))?;
    let now = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let lifetime = Duration::from_secs(exp).saturating_sub(now);
    Token::new(&format!("Bearer {jwt}"), lifetime)
}
