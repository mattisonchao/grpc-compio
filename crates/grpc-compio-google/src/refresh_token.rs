//! Refresh token (`authorized_user`) credentials.

use std::fmt;
use std::sync::Arc;

use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use http::Uri;

use crate::cache::TokenCache;
use crate::error::CredentialsError;
use crate::http::{HttpClient, Request};
use crate::token::{check_type, json_object, ok, parse_token_response, required_str};

/// Google's OAuth 2.0 token endpoint.
const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";

/// An OAuth 2.0 refresh token, exchanged for access tokens: gRPC C++'s
/// `GoogleRefreshTokenCredentials`. `gcloud auth application-default login`
/// writes such a file (`"type": "authorized_user"`).
///
/// Sends `authorization: Bearer <token>`, only over a secure connection.
/// Clones share one token cache, across slots. `Debug` hides the secrets.
#[derive(Clone)]
pub struct RefreshTokenCredentials {
    secrets: Arc<Secrets>,
    token_uri: Uri,
    client: HttpClient,
    cache: TokenCache,
}

struct Secrets {
    client_id: String,
    client_secret: String,
    refresh_token: String,
}

impl fmt::Debug for RefreshTokenCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RefreshTokenCredentials")
            .field("client_id", &self.secrets.client_id)
            .field("token_uri", &self.token_uri)
            .finish_non_exhaustive()
    }
}

impl RefreshTokenCredentials {
    /// Credentials from an `authorized_user` JSON file's contents: its
    /// `client_id`, `client_secret` and `refresh_token`.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::InvalidJson`], [`CredentialsError::MissingField`],
    /// or [`CredentialsError::UnsupportedType`] if `type` isn't
    /// `authorized_user`.
    pub fn from_json(json: impl AsRef<[u8]>) -> Result<Self, CredentialsError> {
        let map = json_object(json.as_ref())?;
        check_type(&map, "authorized_user")?;
        let secrets = Arc::new(Secrets {
            client_id: required_str(&map, "client_id")?,
            client_secret: required_str(&map, "client_secret")?,
            refresh_token: required_str(&map, "refresh_token")?,
        });
        let token_uri = DEFAULT_TOKEN_URI
            .parse()
            .expect("the default token URI is valid");
        Ok(Self::with(secrets, token_uri, HttpClient::default()))
    }

    /// Exchanges the refresh token at `uri` instead of
    /// `https://oauth2.googleapis.com/token`.
    pub fn token_uri(self, uri: Uri) -> Self {
        Self::with(self.secrets, uri, self.client)
    }

    fn with(secrets: Arc<Secrets>, token_uri: Uri, client: HttpClient) -> Self {
        let cache = {
            let secrets = secrets.clone();
            let uri = token_uri.clone();
            let client = client.clone();
            TokenCache::new(move || {
                let request = Request::post_form(
                    uri.clone(),
                    &[
                        ("client_id", &secrets.client_id),
                        ("client_secret", &secrets.client_secret),
                        ("refresh_token", &secrets.refresh_token),
                        ("grant_type", "refresh_token"),
                    ],
                );
                let uri = uri.clone();
                let client = client.clone();
                async move {
                    let response = client
                        .send(request)
                        .await
                        .map_err(|e| format!("token endpoint {uri}: {e}"))?;
                    parse_token_response(&ok(&uri, response)?.body)
                }
            })
        };
        RefreshTokenCredentials {
            secrets,
            token_uri,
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

impl CallCredentials for RefreshTokenCredentials {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.header().await
    }
}
