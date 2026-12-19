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
//! [`Server::authorization_policy`](crate::transport::Server::authorization_policy).
//! The server then checks every call before its handler runs (before the
//! method is even looked up), and fails the calls it denies with
//! `PermissionDenied`.

mod policy;
mod rbac;

pub use policy::PolicyError;
pub use rbac::{
    AuthorizationPolicy, Cidr, HeaderMatch, InvalidCidr, Permission, Principal, Rule, StringMatch,
};
pub(crate) use rbac::{Decision, Facts, Peer};

use crate::Status;
use crate::credentials::AuthType;
use crate::request::ConnectInfo;

/// What a denied call fails with.
const DENIED: &str = "unauthorized RPC request rejected";

/// Checks the call whose head is `head` against every policy: each must
/// allow it.
pub(crate) fn check(
    policies: &[std::sync::Arc<AuthorizationPolicy>],
    head: &http::request::Parts,
) -> Result<(), Status> {
    let policies: Vec<&AuthorizationPolicy> = policies.iter().map(|p| &**p).collect();
    check_all(&policies, head)
}

impl AuthorizationPolicy {
    /// Checks `call` against the policy: `PermissionDenied` when denied.
    /// For [`CallFilter`](crate::transport::CallFilter)s that authorize by
    /// connection or by route, as an xDS server's RBAC filter does.
    #[cfg(feature = "server")]
    pub fn check(&self, call: &crate::transport::IncomingCall<'_>) -> Result<(), Status> {
        check_all(&[self], call.head)
    }
}

/// Checks the call whose head is `head` against every policy: each must
/// allow it.
fn check_all(policies: &[&AuthorizationPolicy], head: &http::request::Parts) -> Result<(), Status> {
    if policies.is_empty() {
        return Ok(());
    }
    let info = head.extensions.get::<ConnectInfo>();
    let tls = info.is_some_and(|i| i.auth.auth_type() == AuthType::Tls);
    let peer = if !tls {
        Peer::Plaintext
    } else if policies.iter().any(|p| p.needs_principals()) {
        names_of(head)
    } else {
        // TLS, but no rule looks at the certificate's names.
        Peer::Tls(Vec::new())
    };
    let facts = Facts {
        path: head.uri.path(),
        authority: head.uri.authority().map(|a| a.as_str()),
        method: head.method.as_str(),
        headers: &head.headers,
        peer: &peer,
        local: info.and_then(|i| i.local),
        remote: info.and_then(|i| i.remote),
    };
    for policy in policies {
        if let Decision::Deny { rule } = policy.decide(&facts) {
            tracing::debug!(
                policy = policy.name(),
                rule = rule.as_deref().unwrap_or("<no allow rule matched>"),
                path = facts.path,
                "call denied by the authorization policy"
            );
            return Err(Status::permission_denied(DENIED));
        }
    }
    Ok(())
}

/// The TLS peer of a call, with the names of its certificate.
fn names_of(head: &http::request::Parts) -> Peer {
    #[cfg(feature = "tls")]
    if let Some(crate::request::PeerCertificates(chain)) = head.extensions.get() {
        return match chain.first().map(|leaf| names::of(leaf)) {
            Some(Some(names)) => Peer::Tls(names),
            // A certificate rustls accepted but we can't read: no
            // authenticated principal may match it.
            Some(None) => Peer::Plaintext,
            None => Peer::Tls(Vec::new()),
        };
    }
    let _ = head;
    Peer::Tls(Vec::new())
}

#[cfg(feature = "tls")]
pub(crate) mod names;
