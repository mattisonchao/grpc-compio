//! Google credentials for grpc-compio: the call credentials gRPC C++ has
//! for Google APIs.
//!
//! | Type | What it sends | gRPC C++ |
//! |---|---|---|
//! | [`DefaultCredentials`] | Whatever application default credentials find | `GoogleDefaultCredentials` |
//! | [`ComputeEngineCredentials`] | The VM's service account access token, from the metadata server | `GoogleComputeEngineCredentials` |
//! | [`ServiceAccountJwtAccessCredentials`] | A JWT signed with a service account key, per service | `ServiceAccountJWTAccessCredentials` |
//! | [`RefreshTokenCredentials`] | Access tokens for an `authorized_user` refresh token | `GoogleRefreshTokenCredentials` |
//! | [`StsCredentials`] | Access tokens from an OAuth 2.0 token exchange (RFC 8693) | `StsCredentials` |
//! | [`ExternalAccountCredentials`] | Access tokens for an external identity (a token file or URL, or AWS): workload and workforce identity federation | `ExternalAccountCredentials` |
//! | [`IdentityTokenCredentials`] | The VM's identity token for an audience (gRFC A83) | `GcpServiceAccountIdentityCallCredentials` |
//! | [`IamCredentials`] | An IAM authorization token and authority selector | `GoogleIAMCredentials` |
//!
//! Each implements [`CallCredentials`](grpc_compio::credentials::CallCredentials),
//! is `Clone + Send + Sync`, and is sent only over a secure connection.
//! Clones share one token cache across slots: a token is refreshed in the
//! background from five minutes before it expires, and in front of the call
//! from one minute before; only one fetch runs at a time. A failed fetch
//! fails the call with `Unavailable`, as in gRPC C++.
//!
//! Tokens are fetched with a small HTTP/1.1 client on grpc-compio's runtime
//! (TLS through rustls, trusting the OS roots, else Mozilla's), so they work
//! on compio and under compio-sim.
//!
//! ```no_run
//! use grpc_compio::client::Endpoint;
//! use grpc_compio_google::DefaultCredentials;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let credentials = DefaultCredentials::new().await?;
//! let endpoint = Endpoint::from_static("https://pubsub.googleapis.com")
//!     .call_credentials(credentials);
//! # Ok(())
//! # }
//! ```

mod cache;
mod compute_engine;
mod default;
mod error;
mod external;
mod http;
mod iam;
mod identity;
mod jwt;
mod rab;
mod refresh_token;
mod sigv4;
mod sts;
mod subject;
mod time;
mod token;

#[cfg(test)]
mod tests;

pub use compute_engine::ComputeEngineCredentials;
pub use default::{CredentialsSource, DefaultCredentials, DefaultCredentialsBuilder};
pub use error::CredentialsError;
pub use external::ExternalAccountCredentials;
pub use iam::IamCredentials;
pub use identity::IdentityTokenCredentials;
pub use jwt::ServiceAccountJwtAccessCredentials;
pub use refresh_token::RefreshTokenCredentials;
pub use sts::{StsCredentials, StsOptions};
