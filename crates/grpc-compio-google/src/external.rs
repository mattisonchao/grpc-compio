//! External account credentials: workload and workforce identity federation.

use std::ffi::OsString;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use http::Uri;
use serde_json::{Map, Value};

use crate::cache::{FetchResult, Token, TokenCache};
use crate::error::CredentialsError;
use crate::http::{HttpClient, Request, Response};
use crate::rab::{IAM_CREDENTIALS, Rab, service_account_url};
use crate::subject::{Source, parse_source, subject_token};
use crate::token::{json_object, ok, optional_str, parse_token_response, required_str};

/// The scope when none is given, and for the token exchange when a service
/// account is impersonated.
const DEFAULT_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const GRANT_TYPE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const REQUESTED_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:access_token";
/// Impersonated token lifetimes, as gRPC C++.
const DEFAULT_LIFETIME: u64 = 3600;
const MIN_LIFETIME: u64 = 600;
const MAX_LIFETIME: u64 = 43_200;

/// Reads an environment variable at fetch time; tests pass their own.
pub(crate) type SharedEnv = Arc<dyn Fn(&str) -> Option<OsString> + Send + Sync>;

/// An external identity (a token in a file or from a URL, or AWS
/// credentials) exchanged for Google access tokens through the Security
/// Token Service, optionally impersonating a service account: gRPC C++'s
/// `ExternalAccountCredentials`, for workload and workforce identity
/// federation. `gcloud iam workload-identity-pools create-cred-config`
/// writes such a file (`"type": "external_account"`).
///
/// The subject token is read or fetched again for every exchange. Sends
/// `authorization: Bearer <token>`, only over a secure connection. Clones
/// share one token cache, across slots. `Debug` hides the client secret.
///
/// ```no_run
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_google::ExternalAccountCredentials;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let config = std::fs::read("credential-configuration.json")?;
/// let endpoint = Endpoint::from_static("https://pubsub.googleapis.com")
///     .call_credentials(ExternalAccountCredentials::from_json(config)?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct ExternalAccountCredentials {
    config: Arc<Config>,
    scopes: Arc<Vec<String>>,
    client: HttpClient,
    env: SharedEnv,
    cache: TokenCache,
    rab: Option<Rab>,
}

impl fmt::Debug for ExternalAccountCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalAccountCredentials")
            .field("audience", &self.config.audience)
            .field("source", &self.config.source.kind())
            .field("scopes", &self.scopes)
            .finish_non_exhaustive()
    }
}

/// The parsed configuration file.
pub(crate) struct Config {
    pub(crate) audience: String,
    subject_token_type: String,
    token_url: String,
    impersonation_url: Option<String>,
    lifetime: u64,
    client_id: Option<String>,
    client_secret: Option<String>,
    workforce_pool_user_project: Option<String>,
    pub(crate) source: Source,
}

impl ExternalAccountCredentials {
    /// Credentials from an `external_account` JSON file's contents, with the
    /// `https://www.googleapis.com/auth/cloud-platform` scope.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::InvalidJson`] or [`CredentialsError::MissingField`]
    /// for a malformed file, [`CredentialsError::UnsupportedType`] if `type`
    /// isn't `external_account` or the AWS `environment_id` isn't `aws1`,
    /// [`CredentialsError::InvalidUri`] for an invalid credential source URL,
    /// and [`CredentialsError::InvalidValue`] for an impersonation lifetime
    /// outside 600–43200 s or a `workforce_pool_user_project` without a
    /// workforce pool audience.
    pub fn from_json(json: impl AsRef<[u8]>) -> Result<Self, CredentialsError> {
        let config = Arc::new(parse(json.as_ref())?);
        Ok(Self::with(
            config,
            Arc::new(Vec::new()),
            HttpClient::default(),
            Arc::new(crate::token::process_env),
        ))
    }

    /// The OAuth scopes to ask for, in place of the default
    /// `https://www.googleapis.com/auth/cloud-platform`; none means the
    /// default.
    pub fn scopes<I, S>(self, scopes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let scopes = scopes.into_iter().map(Into::into).collect();
        Self::with(self.config, Arc::new(scopes), self.client, self.env)
    }

    pub(crate) fn with(
        config: Arc<Config>,
        scopes: Arc<Vec<String>>,
        client: HttpClient,
        env: SharedEnv,
    ) -> Self {
        let cache = {
            let (config, scopes, client, env) =
                (config.clone(), scopes.clone(), client.clone(), env.clone());
            TokenCache::new(move || {
                let (config, scopes, client, env) =
                    (config.clone(), scopes.clone(), client.clone(), env.clone());
                async move { fetch(&config, &scopes, &client, &*env).await }
            })
        };
        let rab = rab_url(&config, IAM_CREDENTIALS)
            .and_then(|url| Rab::create(&url, &*env, client.clone()));
        ExternalAccountCredentials {
            config,
            scopes,
            client,
            env,
            cache,
            rab,
        }
    }

    /// The same credentials reading the environment through `env`.
    #[cfg(test)]
    pub(crate) fn env(self, env: SharedEnv) -> Self {
        Self::with(self.config, self.scopes, self.client, env)
    }

    /// The same credentials with `rab` as their regional access boundary.
    #[cfg(test)]
    pub(crate) fn rab(mut self, rab: Option<Rab>) -> Self {
        self.rab = rab;
        self
    }

    /// Where the regional access boundary is looked up, if it is.
    #[cfg(test)]
    pub(crate) fn rab_uri_for_tests(&self) -> Option<String> {
        self.rab.as_ref().map(Rab::uri)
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

impl CallCredentials for ExternalAccountCredentials {
    async fn metadata(&self, info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.header(info.service_url()).await
    }
}

pub(crate) fn invalid_json(reason: impl Into<String>) -> CredentialsError {
    CredentialsError::InvalidJson {
        reason: reason.into(),
    }
}

fn invalid_value(field: &'static str, reason: impl Into<String>) -> CredentialsError {
    CredentialsError::InvalidValue {
        field,
        reason: reason.into(),
    }
}

/// [`parse`], for tests of what follows from a configuration.
#[cfg(test)]
pub(crate) fn parse_for_tests(json: &[u8]) -> Config {
    parse(json).unwrap()
}

/// Parses the configuration as gRPC C++'s `ExternalAccountCredentials::Create`.
fn parse(json: &[u8]) -> Result<Config, CredentialsError> {
    let map = json_object(json)?;
    let ty = required_str(&map, "type")?;
    if ty != "external_account" {
        return Err(CredentialsError::UnsupportedType(ty));
    }
    let audience = required_str(&map, "audience")?;
    let workforce_pool_user_project = optional_str(&map, "workforce_pool_user_project")?;
    if workforce_pool_user_project.is_some() && workforce_pool_id(&audience).is_none() {
        return Err(invalid_value(
            "workforce_pool_user_project",
            "should not be set for non-workforce pool credentials",
        ));
    }
    let lifetime = match map
        .get("service_account_impersonation")
        .and_then(Value::as_object)
        .and_then(|o| o.get("token_lifetime_seconds"))
    {
        None => DEFAULT_LIFETIME,
        Some(value) => {
            // C++ reads the number from its JSON text: a number or a string.
            let lifetime = match value {
                Value::Number(n) => n.as_u64(),
                Value::String(s) => s.parse().ok(),
                _ => None,
            }
            .ok_or_else(|| invalid_value("token_lifetime_seconds", "must be a number"))?;
            if !(MIN_LIFETIME..=MAX_LIFETIME).contains(&lifetime) {
                return Err(invalid_value(
                    "token_lifetime_seconds",
                    format!("must be between {MIN_LIFETIME} and {MAX_LIFETIME} seconds"),
                ));
            }
            lifetime
        }
    };
    let source = match map.get("credential_source") {
        None => return Err(CredentialsError::MissingField("credential_source")),
        Some(Value::Object(source)) => parse_source(source)?,
        Some(_) => return Err(invalid_json("credential_source is not an object")),
    };
    Ok(Config {
        audience,
        subject_token_type: required_str(&map, "subject_token_type")?,
        token_url: required_str(&map, "token_url")?,
        impersonation_url: optional_str(&map, "service_account_impersonation_url")?,
        lifetime,
        client_id: optional_str(&map, "client_id")?,
        client_secret: optional_str(&map, "client_secret")?,
        workforce_pool_user_project,
        source,
    })
}
/// The pool of a workforce pool audience,
/// `//iam.googleapis.com/locations/<l>/workforcePools/<pool>/providers/<p>`,
/// matched exactly as gRPC C++'s `MatchWorkforcePoolAudience` does.
pub(crate) fn workforce_pool_id(audience: &str) -> Option<&str> {
    let rest = audience.strip_prefix("//iam.googleapis.com")?;
    let rest = rest.strip_prefix("/locations/")?;
    let (location, rest) = rest.split_once("/workforcePools/").unwrap_or((rest, ""));
    if location.contains('/') {
        return None;
    }
    let pool = rest
        .split_once("/providers/")
        .map_or(rest, |(pool, _)| pool);
    (!pool.is_empty() && !pool.contains('/')).then_some(pool)
}

/// The project and pool of a workload identity pool audience,
/// `//iam.googleapis.com/projects/<project>/locations/global/workloadIdentityPools/<pool>/providers/...`,
/// as gRPC C++'s `MatchWorkloadIdentityPoolAudience`.
pub(crate) fn workload_pool(audience: &str) -> Option<(&str, &str)> {
    let rest = audience.strip_prefix("//iam.googleapis.com/projects/")?;
    let (project, rest) = rest.split_once("/locations/global/workloadIdentityPools/")?;
    let (pool, _) = rest.split_once("/providers/")?;
    (!project.is_empty() && !pool.is_empty()).then_some((project, pool))
}

/// Where the regional access boundary of these credentials is looked up, as
/// gRPC C++'s `BuildRegionalAccessBoundaryUrl`: the impersonated service
/// account's, else the workforce pool's, else the workload identity pool's.
pub(crate) fn rab_url(config: &Config, iam: &str) -> Option<String> {
    if let Some(url) = &config.impersonation_url
        && let Some(start) = url.find("serviceAccounts/")
        && let Some(end) = url.find(":generateAccessToken")
        && start + 16 < end
    {
        return Some(service_account_url(iam, &url[start + 16..end]));
    }
    if let Some(pool) = workforce_pool_id(&config.audience) {
        return Some(format!(
            "{iam}/v1/locations/global/workforcePools/{pool}/allowedLocations"
        ));
    }
    workload_pool(&config.audience).map(|(project, pool)| {
        format!("{iam}/v1/projects/{project}/locations/global/workloadIdentityPools/{pool}/allowedLocations")
    })
}

/// Percent-encodes as gRPC C++'s `UrlEncode`: everything but letters,
/// digits and `-_!'()*~.`.
pub(crate) fn cpp_url_encode(s: &str) -> String {
    const SET: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'!')
        .remove(b'\'')
        .remove(b'(')
        .remove(b')')
        .remove(b'*')
        .remove(b'~')
        .remove(b'.');
    percent_encoding::utf8_percent_encode(s, SET).to_string()
}

pub(crate) fn parse_uri(what: &str, uri: &str) -> Result<Uri, String> {
    uri.parse()
        .map_err(|e| format!("invalid {what} {uri:?}: {e}"))
}

/// `request`, sent, with a 200 answer.
pub(crate) async fn send(
    client: &HttpClient,
    what: &str,
    request: Request,
) -> Result<Response, String> {
    let uri = request.uri.clone();
    let response = client
        .send(request)
        .await
        .map_err(|e| format!("{what} {uri}: {e}"))?;
    ok(&uri, response)
}

/// One token: the subject token, exchanged, then maybe impersonated.
async fn fetch(
    config: &Config,
    scopes: &[String],
    client: &HttpClient,
    env: &(dyn Fn(&str) -> Option<OsString> + Send + Sync),
) -> FetchResult {
    let subject_token = subject_token(config, client, env).await?;
    let scope = if config.impersonation_url.is_some() || scopes.is_empty() {
        DEFAULT_SCOPE.to_owned()
    } else {
        scopes.join(" ")
    };
    let mut options = Map::new();
    if config.client_id.is_none() && config.client_secret.is_none() {
        let project = config
            .workforce_pool_user_project
            .clone()
            .unwrap_or_default();
        options.insert("userProject".to_owned(), Value::String(project));
    }
    let body = [
        ("audience", config.audience.as_str()),
        ("grant_type", GRANT_TYPE),
        ("requested_token_type", REQUESTED_TOKEN_TYPE),
        ("subject_token_type", config.subject_token_type.as_str()),
        ("subject_token", subject_token.as_str()),
        ("scope", scope.as_str()),
        ("options", &Value::Object(options).to_string()),
    ]
    .iter()
    .map(|(k, v)| format!("{k}={}", cpp_url_encode(v)))
    .collect::<Vec<_>>()
    .join("&");
    let mut request = form(parse_uri("token_url", &config.token_url)?, body)
        .header("x-goog-api-client", metrics_header(config));
    if let (Some(id), Some(secret)) = (&config.client_id, &config.client_secret)
        && !id.is_empty()
        && !secret.is_empty()
    {
        let basic = STANDARD.encode(format!("{id}:{secret}"));
        request = request.header("Authorization", format!("Basic {basic}"));
    }
    let response = send(client, "token exchange", request).await?;
    let Some(impersonation_url) = &config.impersonation_url else {
        return parse_token_response(&response.body);
    };
    let json: Value = serde_json::from_slice(&response.body)
        .map_err(|e| format!("invalid token exchange response: {e}"))?;
    let access_token = json
        .get("access_token")
        .and_then(Value::as_str)
        .ok_or("the token exchange response has no access_token")?;
    let scopes = if scopes.is_empty() {
        DEFAULT_SCOPE.to_owned()
    } else {
        scopes.join(" ")
    };
    let body = format!(
        "scope={}&lifetime={}s",
        cpp_url_encode(&scopes),
        config.lifetime
    );
    let request = form(
        parse_uri("service_account_impersonation_url", impersonation_url)?,
        body,
    )
    .header("Authorization", format!("Bearer {access_token}"));
    let response = send(client, "service account impersonation", request).await?;
    impersonated_token(&response.body, SystemTime::now())
}

/// A form POST of an already encoded `body`.
fn form(uri: Uri, body: String) -> Request {
    Request {
        method: "POST",
        uri,
        headers: vec![(
            "Content-Type".to_owned(),
            "application/x-www-form-urlencoded".to_owned(),
        )],
        body: body.into_bytes(),
    }
}

/// The token in an impersonation response: `accessToken`, valid until
/// `expireTime` (RFC 3339); `now` is the wall clock.
pub(crate) fn impersonated_token(body: &[u8], now: SystemTime) -> FetchResult {
    let json: Value = serde_json::from_slice(body)
        .map_err(|e| format!("invalid service account impersonation response: {e}"))?;
    let token = json
        .get("accessToken")
        .and_then(Value::as_str)
        .ok_or("the impersonation response has no accessToken")?;
    let expire = json
        .get("expireTime")
        .and_then(Value::as_str)
        .and_then(crate::time::parse_rfc3339)
        .ok_or("the impersonation response has no valid expireTime")?;
    let now = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
    let lifetime = Duration::from_secs(expire.saturating_sub(now).max(0) as u64);
    Token::new(&format!("Bearer {token}"), lifetime)
}

/// C++'s `x-goog-api-client` value, naming this library.
fn metrics_header(config: &Config) -> String {
    format!(
        "gl-rust/unknown auth/{} google-byoid-sdk source/{} sa-impersonation/{} config-lifetime/{}",
        env!("CARGO_PKG_VERSION"),
        config.source.kind(),
        config.impersonation_url.is_some(),
        config.lifetime != DEFAULT_LIFETIME,
    )
}
