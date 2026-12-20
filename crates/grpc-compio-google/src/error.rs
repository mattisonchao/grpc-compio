//! The error building credentials returns.

use std::io;
use std::path::PathBuf;

/// Why credentials couldn't be built.
///
/// Fetching a token never returns this: a failed fetch fails the call it was
/// for with `Unavailable`, as gRPC C++ does.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum CredentialsError {
    /// Application default credentials found nothing: no credentials file
    /// and no metadata server.
    #[error("no Google application default credentials found")]
    NotFound,
    /// A credentials or token file couldn't be read.
    #[error("cannot read {}: {source}", path.display())]
    Io {
        /// The file.
        path: PathBuf,
        /// What reading it returned.
        #[source]
        source: io::Error,
    },
    /// A credentials file isn't valid JSON, or a field has the wrong type.
    #[error("invalid credentials JSON: {reason}")]
    InvalidJson {
        /// What is wrong with it.
        reason: String,
    },
    /// A credentials file lacks a field it needs.
    #[error("credentials JSON lacks the field {0:?}")]
    MissingField(&'static str),
    /// A credentials file's `type` isn't supported: `external_account`,
    /// `impersonated_service_account` and others.
    #[error("unsupported credentials type {0:?}")]
    UnsupportedType(String),
    /// A service account's private key can't be used for RS256.
    #[error("invalid private key: {0}")]
    InvalidKey(String),
    /// A URI is invalid, or has a scheme other than `http` or `https`.
    #[error("invalid URI: {0}")]
    InvalidUri(String),
    /// A value isn't valid in a gRPC metadata header.
    #[error("invalid metadata value for {0}")]
    InvalidMetadata(&'static str),
    /// A field has a value gRPC C++ refuses.
    #[error("invalid {field}: {reason}")]
    InvalidValue {
        /// The field.
        field: &'static str,
        /// What is wrong with it.
        reason: String,
    },
    /// An environment variable is missing or invalid.
    #[error("environment variable {name}: {reason}")]
    EnvVar {
        /// The variable.
        name: &'static str,
        /// What is wrong with it.
        reason: String,
    },
}
