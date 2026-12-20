//! Authorization: which calls a server lets through.
//!
//! An [`AuthorizationPolicy`] holds deny and allow [`Rule`]s over who
//! calls ([`Principal`]: the client certificate's names, its address,
//! headers) and what they call ([`Permission`]: paths, headers, the server
//! address and port), as gRPC's RBAC (gRFC A41) has them. Build one in
//! code, or parse gRPC's JSON policy (gRFC A43) with
//! [`AuthorizationPolicy::from_json`].
//!
//! Give it to
//! [`Server::authorization_policy`](crate::server::Server::authorization_policy),
//! or keep it in a file that a [`PolicyFileWatcher`] reads again while the
//! server runs, and give the watcher to
//! [`Server::authorization_policy_watcher`](crate::server::Server::authorization_policy_watcher).
//! The server then checks every call before its handler runs (before the
//! method is even looked up), and fails the calls it denies with
//! `PermissionDenied`.

mod check;
#[cfg(feature = "tls")]
pub(crate) mod names;
mod policy;
mod rbac;
mod watcher;

pub use policy::PolicyError;
pub use rbac::{
    AuthorizationPolicy, Cidr, HeaderMatch, InvalidCidr, Permission, Principal, Rule, StringMatch,
};
#[cfg(feature = "server")]
pub(crate) use watcher::Policies;
pub use watcher::PolicyFileWatcher;

use self::check::check_all;
