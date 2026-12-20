//! Audit logging on the decision path (gRFC A59).

use std::sync::{Arc, Mutex};

use super::*;
use crate::authz::{
    AuditCondition, AuditContext, AuditLogger, Permission, Principal, Rule, StringMatch,
};

/// What a logger was told: method, principal, policy, rule, authorized.
type Entry = (String, Option<String>, String, Option<String>, bool);

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Entry>>>);

impl Recorder {
    fn take(&self) -> Vec<Entry> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

impl AuditLogger for Recorder {
    fn log(&self, c: &AuditContext<'_>) {
        self.0.lock().unwrap().push((
            c.rpc_method().to_owned(),
            c.principal().map(str::to_owned),
            c.policy_name().to_owned(),
            c.matched_rule().map(str::to_owned),
            c.is_authorized(),
        ));
    }
}

fn head(path: &str) -> http::request::Parts {
    http::Request::post(path).body(()).unwrap().into_parts().0
}

fn rule(name: &str, path: &str) -> Rule {
    Rule::new(name)
        .principal(Principal::Any)
        .permission(Permission::Path(StringMatch::exact(path)))
}

/// Denies /p.S/Deny, allows /p.S/Allow, and denies the rest (no rule).
fn policy(condition: AuditCondition, recorder: &Recorder) -> AuthorizationPolicy {
    AuthorizationPolicy::new("audited")
        .deny_rule(rule("deny-rule", "/p.S/Deny"))
        .allow_rule(rule("allow-rule", "/p.S/Allow"))
        .audit_condition(condition)
        .audit_logger(recorder.clone())
}

fn entry(path: &str, rule: Option<&str>, authorized: bool) -> Entry {
    (
        path.to_owned(),
        None,
        "audited".to_owned(),
        rule.map(str::to_owned),
        authorized,
    )
}

/// Each call is logged at most once, by the condition (A59's table).
#[test]
fn each_condition_logs_its_decisions() {
    let deny = entry("/p.S/Deny", Some("deny-rule"), false);
    let allow = entry("/p.S/Allow", Some("allow-rule"), true);
    let other = entry("/p.S/Other", None, false);
    for (condition, expected) in [
        (AuditCondition::None, vec![]),
        (AuditCondition::OnDeny, vec![deny.clone(), other.clone()]),
        (AuditCondition::OnAllow, vec![allow.clone()]),
        (
            AuditCondition::OnDenyAndAllow,
            vec![deny.clone(), allow.clone(), other.clone()],
        ),
    ] {
        let recorder = Recorder::default();
        let p = policy(condition, &recorder);
        assert!(check_all(&[&p], &head("/p.S/Deny")).is_err());
        assert!(check_all(&[&p], &head("/p.S/Allow")).is_ok());
        assert!(check_all(&[&p], &head("/p.S/Other")).is_err());
        assert_eq!(recorder.take(), expected, "{condition:?}");
    }
}

/// Every logger runs; a policy without loggers logs nothing; and a later
/// policy isn't asked (or logged) once an earlier one denies.
#[test]
fn every_logger_of_every_policy_that_decides() {
    let (a, b, c) = (
        Recorder::default(),
        Recorder::default(),
        Recorder::default(),
    );
    let first = policy(AuditCondition::OnDenyAndAllow, &a).audit_logger(b.clone());
    let second = policy(AuditCondition::OnDenyAndAllow, &c);
    let silent = AuthorizationPolicy::new("silent")
        .allow_rule(rule("all", "/p.S/Allow"))
        .audit_condition(AuditCondition::OnDenyAndAllow);
    assert!(check_all(&[&silent, &first, &second], &head("/p.S/Allow")).is_ok());
    assert_eq!(a.take().len(), 1);
    assert_eq!(b.take().len(), 1);
    assert_eq!(c.take().len(), 1);
    assert!(check_all(&[&first, &second], &head("/p.S/Deny")).is_err());
    assert_eq!((a.take().len(), b.take().len(), c.take().len()), (1, 1, 0));
}
