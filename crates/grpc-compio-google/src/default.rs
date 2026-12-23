//! Application default credentials.

use std::path::{Path, PathBuf};
use std::time::Duration;

use grpc_compio::Status;
use grpc_compio::credentials::{CallCredentials, ChannelCredentials, CredentialsRequest};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::transport::ClientTlsConfig;
use http::Uri;

use crate::compute_engine::ComputeEngineCredentials;
use crate::error::CredentialsError;
use crate::external::ExternalAccountCredentials;
use crate::http::{HttpClient, Request};
use crate::jwt::ServiceAccountJwtAccessCredentials;
use crate::refresh_token::RefreshTokenCredentials;
use crate::token::{
    Env, MetadataServer, join, json_object, metadata_server_from_env, process_env, read_file,
    required_str,
};

/// Names the credentials file, as in every Google auth library.
const CREDENTIALS_ENV: &str = "GOOGLE_APPLICATION_CREDENTIALS";
/// gcloud's file, under the config directory.
const WELL_KNOWN_FILE: &str = "application_default_credentials.json";
/// How long the metadata server probe may take.
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// Where [`DefaultCredentials`] found its credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CredentialsSource {
    /// The file `GOOGLE_APPLICATION_CREDENTIALS` names, or
    /// [`DefaultCredentialsBuilder::credentials_file`].
    EnvironmentFile(PathBuf),
    /// gcloud's well-known file.
    WellKnownFile(PathBuf),
    /// The GCE metadata server.
    MetadataServer,
}

#[derive(Debug, Clone)]
enum Kind {
    Jwt(ServiceAccountJwtAccessCredentials),
    RefreshToken(RefreshTokenCredentials),
    ComputeEngine(ComputeEngineCredentials),
    External(ExternalAccountCredentials),
}

/// Google's application default credentials: gRPC C++'s
/// `GoogleDefaultCredentials`, found in the same order:
///
/// 1. the file `GOOGLE_APPLICATION_CREDENTIALS` names;
/// 2. gcloud's well-known file,
///    `$HOME/.config/gcloud/application_default_credentials.json`
///    (`%APPDATA%\gcloud\...` on Windows);
/// 3. the GCE metadata server, if a probe of it answers as Google's.
///
/// A file of type `service_account` gives
/// [`ServiceAccountJwtAccessCredentials`], one of type `authorized_user`
/// [`RefreshTokenCredentials`], one of type `external_account`
/// [`ExternalAccountCredentials`], and the metadata server
/// [`ComputeEngineCredentials`]. As in C++, a file that can't be used is
/// skipped for the next stage; when no stage works, the first such file's
/// error is returned, else [`CredentialsError::NotFound`].
///
/// ```no_run
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_google::DefaultCredentials;
///
/// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
/// let credentials = DefaultCredentials::new().await?;
/// let endpoint = Endpoint::from_static("https://pubsub.googleapis.com")
///     .call_credentials(credentials);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct DefaultCredentials {
    kind: Kind,
    source: CredentialsSource,
}

impl DefaultCredentials {
    /// Finds the application default credentials.
    ///
    /// # Errors
    ///
    /// [`CredentialsError::NotFound`], or the error of a credentials file
    /// that exists but can't be used.
    pub async fn new() -> Result<Self, CredentialsError> {
        Self::builder().build().await
    }

    /// A builder that overrides where credentials are looked for.
    pub fn builder() -> DefaultCredentialsBuilder {
        DefaultCredentialsBuilder::default()
    }

    /// Where the credentials came from.
    pub fn source(&self) -> &CredentialsSource {
        &self.source
    }

    /// gRPC C++'s channel `GoogleDefaultCredentials`: TLS with the default
    /// roots, carrying these call credentials.
    ///
    /// That is what gRPC C++ uses for every target that isn't a grpclb or
    /// xDS backend. C++ also picks ALTS for those backends on Google Cloud;
    /// grpc-compio doesn't choose transport security per backend yet. To
    /// secure a channel with ALTS yourself, use grpc-compio-alts's
    /// handshaker and add these call credentials to the endpoint:
    ///
    /// ```ignore
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio_alts::AltsClient;
    /// use grpc_compio_google::DefaultCredentials;
    ///
    /// let credentials = DefaultCredentials::new().await?;
    /// let channel = Endpoint::from_static("http://backend.internal:50051")
    ///     .handshaker_with(AltsClient::new)?
    ///     .call_credentials(credentials)
    ///     .connect_lazy();
    /// ```
    pub fn channel_credentials(&self) -> ChannelCredentials {
        ChannelCredentials::tls(ClientTlsConfig::new()).call_credentials(self.clone())
    }

    pub(crate) async fn header(&self, service_url: &str) -> Result<MetadataMap, Status> {
        match &self.kind {
            Kind::Jwt(c) => c.header(service_url),
            Kind::RefreshToken(c) => c.header().await,
            Kind::ComputeEngine(c) => c.header(service_url).await,
            Kind::External(c) => c.header(service_url).await,
        }
    }
}

impl CallCredentials for DefaultCredentials {
    async fn metadata(&self, info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        self.header(info.service_url()).await
    }
}

/// Overrides for [`DefaultCredentials`]: where each stage looks.
#[derive(Debug, Clone, Default)]
pub struct DefaultCredentialsBuilder {
    /// `None`: from the environment. `Some(None)`: skipped.
    credentials_file: Option<Option<PathBuf>>,
    well_known_file: Option<Option<PathBuf>>,
    metadata_server: Option<Uri>,
    /// Tests only: where an `authorized_user` file's refresh token is
    /// exchanged, in place of Google's endpoint.
    #[cfg(test)]
    token_uri: Option<Uri>,
}

impl DefaultCredentialsBuilder {
    /// The credentials file, in place of `GOOGLE_APPLICATION_CREDENTIALS`;
    /// `None` skips this stage.
    pub fn credentials_file(mut self, path: impl Into<Option<PathBuf>>) -> Self {
        self.credentials_file = Some(path.into());
        self
    }

    /// gcloud's file, in place of its usual path; `None` skips this stage.
    pub fn well_known_file(mut self, path: impl Into<Option<PathBuf>>) -> Self {
        self.well_known_file = Some(path.into());
        self
    }

    /// The metadata server, in place of `http://metadata.google.internal.`
    /// or `GCE_METADATA_HOST`.
    pub fn metadata_server(mut self, uri: Uri) -> Self {
        self.metadata_server = Some(uri);
        self
    }

    /// Tests only: exchanges an `authorized_user` file's refresh token at
    /// `uri`. A file's own `token_uri` field stays ignored, as in gRPC C++.
    #[cfg(test)]
    pub(crate) fn token_uri(mut self, uri: Uri) -> Self {
        self.token_uri = Some(uri);
        self
    }

    /// Finds the credentials.
    ///
    /// # Errors
    ///
    /// As [`DefaultCredentials::new`].
    pub async fn build(self) -> Result<DefaultCredentials, CredentialsError> {
        self.build_with(&process_env).await
    }

    pub(crate) async fn build_with(
        self,
        env: Env<'_>,
    ) -> Result<DefaultCredentials, CredentialsError> {
        #[cfg(test)]
        let token_uri = self.token_uri.clone();
        #[cfg(not(test))]
        let token_uri = None;
        let mut first_error = None;
        let env_file = self
            .credentials_file
            .unwrap_or_else(|| env(CREDENTIALS_ENV).map(PathBuf::from));
        if let Some(path) = env_file {
            match from_file(&path, token_uri.as_ref()) {
                Ok(kind) => {
                    return Ok(DefaultCredentials {
                        kind,
                        source: CredentialsSource::EnvironmentFile(path),
                    });
                }
                Err(e) => {
                    tracing::warn!("{CREDENTIALS_ENV}: {e}");
                    first_error.get_or_insert(e);
                }
            }
        }
        let well_known = self.well_known_file.unwrap_or_else(|| well_known_path(env));
        if let Some(path) = well_known {
            match from_file(&path, token_uri.as_ref()) {
                Ok(kind) => {
                    return Ok(DefaultCredentials {
                        kind,
                        source: CredentialsSource::WellKnownFile(path),
                    });
                }
                // A missing well-known file is the usual case, not an error.
                Err(CredentialsError::Io { source, .. })
                    if source.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    tracing::warn!("gcloud's credentials file: {e}");
                    first_error.get_or_insert(e);
                }
            }
        }
        let server = match self.metadata_server {
            Some(uri) => Ok(uri),
            None => metadata_server_from_env(env),
        };
        let client = HttpClient::default();
        if on_gce(&client, &server).await {
            return Ok(DefaultCredentials {
                kind: Kind::ComputeEngine(ComputeEngineCredentials::with(server, client)),
                source: CredentialsSource::MetadataServer,
            });
        }
        Err(first_error.unwrap_or(CredentialsError::NotFound))
    }
}

/// gcloud's well-known file, if the home directory is known.
pub(crate) fn well_known_path(env: Env<'_>) -> Option<PathBuf> {
    let (var, dirs): (&str, &[&str]) = if cfg!(windows) {
        ("APPDATA", &["gcloud"]) // coverage: platform (Windows: gcloud's file under APPDATA)
    } else {
        ("HOME", &[".config", "gcloud"])
    };
    let mut path = PathBuf::from(env(var)?);
    path.extend(dirs);
    path.push(WELL_KNOWN_FILE);
    Some(path)
}

/// The credentials in the file at `path`; `token_uri` (tests only) replaces
/// Google's token endpoint for an `authorized_user` file.
fn from_file(path: &Path, token_uri: Option<&Uri>) -> Result<Kind, CredentialsError> {
    let json = read_file(path)?;
    let ty = required_str(&json_object(&json)?, "type")?;
    match ty.as_str() {
        "service_account" => Ok(Kind::Jwt(ServiceAccountJwtAccessCredentials::from_json(
            json,
        )?)),
        "authorized_user" => {
            let credentials = RefreshTokenCredentials::from_json(json)?;
            Ok(Kind::RefreshToken(match token_uri {
                Some(uri) => credentials.token_uri(uri.clone()),
                None => credentials,
            }))
        }
        "external_account" => Ok(Kind::External(ExternalAccountCredentials::from_json(json)?)),
        _ => Err(CredentialsError::UnsupportedType(ty)),
    }
}

/// Whether the metadata server answers, with `Metadata-Flavor: Google`.
async fn on_gce(client: &HttpClient, server: &MetadataServer) -> bool {
    let Ok(base) = server else {
        return false;
    };
    let Ok(uri) = join(base, "/") else {
        return false;
    };
    let request = Request::get(uri).header("Metadata-Flavor", "Google");
    match client.clone().timeout(PROBE_TIMEOUT).send(request).await {
        Ok(response) => response.header("metadata-flavor") == Some("Google"),
        Err(e) => {
            tracing::debug!("no GCE metadata server: {e}");
            false
        }
    }
}
