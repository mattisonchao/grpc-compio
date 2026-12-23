//! OAuth 2.0 token exchange (RFC 8693) credentials.

use std::path::PathBuf;

use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use http::Uri;

use crate::cache::TokenCache;
use crate::error::CredentialsError;
use crate::http::{HttpClient, Request};
use crate::token::{
    Env, check_http_uri, json_object, ok, optional_str, parse_http_uri, parse_token_response,
    process_env, read_file, required_str,
};

/// Names a JSON file of [`StsOptions`], as in gRPC C++.
const STS_ENV: &str = "STS_CREDENTIALS";
const GRANT_TYPE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";

/// The settings of [`StsCredentials`]: gRPC C++'s `StsCredentialsOptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StsOptions {
    token_exchange_service_uri: Uri,
    resource: Option<String>,
    audience: Option<String>,
    scope: Option<String>,
    requested_token_type: Option<String>,
    subject_token_path: PathBuf,
    subject_token_type: String,
    actor_token_path: Option<PathBuf>,
    actor_token_type: Option<String>,
}

impl StsOptions {
    /// Exchanges the token in the file at `subject_token_path`, of type
    /// `subject_token_type`, at `token_exchange_service_uri`.
    pub fn new(
        token_exchange_service_uri: Uri,
        subject_token_path: impl Into<PathBuf>,
        subject_token_type: impl Into<String>,
    ) -> Self {
        StsOptions {
            token_exchange_service_uri,
            resource: None,
            audience: None,
            scope: None,
            requested_token_type: None,
            subject_token_path: subject_token_path.into(),
            subject_token_type: subject_token_type.into(),
            actor_token_path: None,
            actor_token_type: None,
        }
    }

    /// Options from JSON with the fields of gRPC C++'s
    /// `StsCredentialsOptionsFromJson`: `token_exchange_service_uri`,
    /// `subject_token_path` and `subject_token_type` (required), and
    /// `resource`, `audience`, `scope`, `requested_token_type`,
    /// `actor_token_path` and `actor_token_type`.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::InvalidJson`], [`CredentialsError::MissingField`]
    /// or [`CredentialsError::InvalidUri`].
    pub fn from_json(json: impl AsRef<[u8]>) -> Result<Self, CredentialsError> {
        let map = json_object(json.as_ref())?;
        let uri = parse_http_uri(&required_str(&map, "token_exchange_service_uri")?)?;
        Ok(StsOptions::new(
            uri,
            required_str(&map, "subject_token_path")?,
            required_str(&map, "subject_token_type")?,
        )
        .resource(optional_str(&map, "resource")?)
        .audience(optional_str(&map, "audience")?)
        .scope(optional_str(&map, "scope")?)
        .requested_token_type(optional_str(&map, "requested_token_type")?)
        .actor_token_path(optional_str(&map, "actor_token_path")?.map(PathBuf::from))
        .actor_token_type(optional_str(&map, "actor_token_type")?))
    }

    /// Options from the JSON file the `STS_CREDENTIALS` environment variable
    /// names, as in gRPC C++.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::EnvVar`] if it isn't set, [`CredentialsError::Io`],
    /// or what [`from_json`](Self::from_json) returns.
    pub fn from_env() -> Result<Self, CredentialsError> {
        Self::from_env_with(&process_env)
    }

    pub(crate) fn from_env_with(env: Env<'_>) -> Result<Self, CredentialsError> {
        let path = env(STS_ENV).ok_or_else(|| CredentialsError::EnvVar {
            name: STS_ENV,
            reason: "not set".to_owned(),
        })?;
        Self::from_json(read_file(PathBuf::from(path).as_path())?)
    }

    /// The `resource` parameter: the service the token is for.
    pub fn resource(mut self, resource: impl Into<Option<String>>) -> Self {
        self.resource = resource.into();
        self
    }

    /// The `audience` parameter.
    pub fn audience(mut self, audience: impl Into<Option<String>>) -> Self {
        self.audience = audience.into();
        self
    }

    /// The `scope` parameter.
    pub fn scope(mut self, scope: impl Into<Option<String>>) -> Self {
        self.scope = scope.into();
        self
    }

    /// The `requested_token_type` parameter.
    pub fn requested_token_type(mut self, token_type: impl Into<Option<String>>) -> Self {
        self.requested_token_type = token_type.into();
        self
    }

    /// A file holding the `actor_token`.
    pub fn actor_token_path(mut self, path: impl Into<Option<PathBuf>>) -> Self {
        self.actor_token_path = path.into();
        self
    }

    /// The `actor_token_type` parameter.
    pub fn actor_token_type(mut self, token_type: impl Into<Option<String>>) -> Self {
        self.actor_token_type = token_type.into();
        self
    }

    /// The token exchange request, reading the token files now.
    pub(crate) fn request(&self) -> Result<Request, String> {
        let read = |path: &PathBuf| {
            let bytes = read_file(path).map_err(|e| e.to_string())?;
            String::from_utf8(bytes).map_err(|_| format!("{} is not UTF-8", path.display()))
        };
        let subject_token = read(&self.subject_token_path)?;
        let actor_token = self.actor_token_path.as_ref().map(read).transpose()?;
        let mut form = vec![
            ("grant_type", GRANT_TYPE),
            ("subject_token", subject_token.as_str()),
            ("subject_token_type", self.subject_token_type.as_str()),
        ];
        let optional = [
            ("resource", self.resource.as_deref()),
            ("audience", self.audience.as_deref()),
            ("scope", self.scope.as_deref()),
            ("requested_token_type", self.requested_token_type.as_deref()),
            ("actor_token", actor_token.as_deref()),
            ("actor_token_type", self.actor_token_type.as_deref()),
        ];
        form.extend(optional.into_iter().filter_map(|(k, v)| Some((k, v?))));
        Ok(Request::post_form(
            self.token_exchange_service_uri.clone(),
            &form,
        ))
    }
}

/// Access tokens from an OAuth 2.0 token exchange service (RFC 8693): gRPC
/// C++'s `StsCredentials`. The subject and actor token files are read again
/// for every exchange, so they can be rotated.
///
/// Sends `authorization: Bearer <token>`, only over a secure connection.
/// Clones share one token cache, across slots.
#[derive(Debug, Clone)]
pub struct StsCredentials {
    cache: TokenCache,
}

impl StsCredentials {
    /// Credentials with `options`.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::InvalidUri`] if the token exchange service URI
    /// isn't `http` or `https`.
    pub fn new(options: StsOptions) -> Result<Self, CredentialsError> {
        Self::with(options, HttpClient::default())
    }

    pub(crate) fn with(options: StsOptions, client: HttpClient) -> Result<Self, CredentialsError> {
        check_http_uri(&options.token_exchange_service_uri)?;
        let cache = TokenCache::new(move || {
            let request = options.request();
            let client = client.clone();
            async move {
                let request = request?;
                let uri = request.uri.clone();
                let response = client
                    .send(request)
                    .await
                    .map_err(|e| format!("token exchange service {uri}: {e}"))?;
                parse_token_response(&ok(&uri, response)?.body)
            }
        });
        Ok(StsCredentials { cache })
    }

    pub(crate) async fn header(&self) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", self.cache.get().await?);
        Ok(metadata)
    }
}

impl CallCredentials for StsCredentials {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.header().await
    }
}
