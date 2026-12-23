use super::audit::AuditContext;
#[cfg(feature = "tls")]
use super::names;
use super::rbac::AuthorizationPolicy;
use super::rbac::{Decision, Facts, Peer};
use crate::Status;
use crate::credentials::AuthKind;
use crate::request::ConnectInfo;

/// What a denied call fails with.
const DENIED: &str = "unauthorized RPC request rejected";

impl AuthorizationPolicy {
    /// Checks `call` against the policy: `PermissionDenied` when denied.
    /// For [`CallFilter`](crate::server::__internal::CallFilter)s that authorize by
    /// connection or by route, as an xDS server's RBAC filter does.
    #[cfg(feature = "server")]
    pub fn check(&self, call: &crate::server::IncomingCall<'_>) -> Result<(), Status> {
        check_all(&[self], call.head)
    }
}

/// Checks the call whose head is `head` against every policy: each must
/// allow it.
pub(super) fn check_all(
    policies: &[&AuthorizationPolicy],
    head: &http::request::Parts,
) -> Result<(), Status> {
    if policies.is_empty() {
        return Ok(());
    }
    let info = head.extensions.get::<ConnectInfo>();
    let tls = info.is_some_and(|i| i.auth.kind() == AuthKind::Tls);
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
    // The client's SPIFFE ID, read once and only if a logger needs it.
    let mut spiffe_id: Option<Option<String>> = None;
    for policy in policies {
        let decision = policy.decide(&facts);
        let (condition, loggers) = policy.auditing();
        let authorized = matches!(decision, Decision::Allow { .. });
        if !loggers.is_empty() && condition.holds(authorized) {
            let principal =
                spiffe_id.get_or_insert_with(|| if tls { spiffe_id_of(head) } else { None });
            let matched_rule = match &decision {
                Decision::Allow { rule } => Some(rule.as_str()),
                Decision::Deny { rule } => rule.as_deref(),
            }
            // An unnamed rule (an xDS DENY config's catch-all) is no rule to
            // report: C++ gives "" for both.
            .filter(|rule| !rule.is_empty());
            let context = AuditContext {
                rpc_method: facts.path,
                principal: principal.as_deref(),
                policy_name: policy.name(),
                matched_rule,
                authorized,
            };
            for logger in loggers {
                logger.log(&context);
            }
        }
        if let Decision::Deny { rule } = decision {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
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

/// The SPIFFE ID of a TLS call's client certificate, as gRPC C++ gives
/// audit loggers (its `x509_spiffe_id` peer property).
fn spiffe_id_of(head: &http::request::Parts) -> Option<String> {
    #[cfg(feature = "tls")]
    if let Some(crate::request::PeerCertificates(chain)) = head.extensions.get() {
        return chain.first().and_then(|leaf| names::spiffe_id(leaf));
    }
    let _ = head;
    None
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

#[cfg(test)]
mod tests;
