//! Credentials: how a connection is secured, and what each call carries.
//!
//! - [`Protection`] and [`AuthInfo`] say how well a connection is
//!   protected. Servers report them to handlers through
//!   [`Request::auth_info`](crate::Request::auth_info).
//! - Local credentials accept only connections that never leave the
//!   machine: Unix domain sockets, in-process transports and loopback TCP.
//!   See [`Server::local_credentials`](crate::server::Server::local_credentials)
//!   and [`ChannelCredentials::local`].
//! - [`CallCredentials`] add metadata to each call, such as a
//!   [`BearerToken`]; [`ChannelCredentials`] combine how connections are
//!   secured with call credentials.

mod auth_info;
#[cfg(feature = "client")]
mod call;
#[cfg(feature = "client")]
mod channel;
#[cfg(test)]
mod tests;

#[allow(deprecated)]
pub use self::auth_info::{AuthInfo, AuthKind, AuthType, Protection, SecurityLevel};
#[cfg(feature = "client")]
#[allow(deprecated)]
pub use call::{
    BearerToken, CallCredentials, CredentialsRequest, PerCallCredentials, RequestInfo, TokenError,
};
#[cfg(feature = "client")]
pub(crate) use call::{Binding, CallCredentialsList};
#[cfg(feature = "client")]
pub use channel::ChannelCredentials;
#[cfg(feature = "client")]
pub(crate) use channel::Kind as ChannelKind;
