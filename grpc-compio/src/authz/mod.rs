//! Authorization: which calls a server lets through, by gRPC's
//! authorization policy (gRFC A43).
//!
//! Parse a policy with [`AuthorizationPolicy::from_json`] and give it to
//! [`Server::authorization_policy`](crate::transport::Server::authorization_policy).
//! The server then checks every call before its handler runs (before the
//! method is even looked up), and fails the calls the policy denies with
//! `PermissionDenied`.

mod policy;

pub use policy::{AuthorizationPolicy, PolicyError};
pub(crate) use policy::{Decision, Facts, Peer};

use crate::Status;
use crate::credentials::AuthType;
use crate::request::ConnectInfo;

/// What a denied call fails with.
const DENIED: &str = "unauthorized RPC request rejected";

/// Checks the call whose head is `head` against `policy`.
pub(crate) fn check(
    policy: &AuthorizationPolicy,
    head: &http::request::Parts,
) -> Result<(), Status> {
    let peer = if policy.needs_principals() {
        peer_of(head)
    } else {
        // No rule looks at it.
        Peer::Plaintext
    };
    let facts = Facts {
        path: head.uri.path(),
        headers: &head.headers,
        peer: &peer,
    };
    match policy.decide(&facts) {
        Decision::Allow { .. } => Ok(()),
        Decision::Deny { rule } => {
            tracing::debug!(
                policy = policy.name(),
                rule = rule.as_deref().unwrap_or("<no allow rule matched>"),
                path = facts.path,
                "call denied by the authorization policy"
            );
            Err(Status::permission_denied(DENIED))
        }
    }
}

/// The peer of a call, as principals see it.
fn peer_of(head: &http::request::Parts) -> Peer {
    let tls = head
        .extensions
        .get::<ConnectInfo>()
        .is_some_and(|info| info.auth.auth_type() == AuthType::Tls);
    if !tls {
        return Peer::Plaintext;
    }
    #[cfg(feature = "tls")]
    if let Some(crate::request::PeerCertificates(chain)) = head.extensions.get() {
        return match chain.first().map(|leaf| names::of(leaf)) {
            Some(Some(names)) => Peer::Tls(names),
            // A certificate rustls accepted but we can't read: no principal
            // may match it.
            Some(None) => Peer::Plaintext,
            None => Peer::Tls(Vec::new()),
        };
    }
    Peer::Tls(Vec::new())
}

#[cfg(feature = "tls")]
pub(crate) mod names;
