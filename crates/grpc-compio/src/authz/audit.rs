//! Audit logging of authorization decisions (gRFC A59): the context a
//! logger sees, the logger and factory traits, the built-in stdout logger,
//! and the process-wide registry of factories.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::fmt;
use std::io::Write;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

use super::policy::PolicyError;

/// When an authorization policy calls its audit loggers (gRFC A59).
///
/// Deny and allow are the policy's decision for the call: a call denied
/// because a deny rule matched and one denied because no allow rule matched
/// are both a deny.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuditCondition {
    /// Never.
    #[default]
    None,
    /// When the policy denies the call.
    OnDeny,
    /// When the policy allows the call.
    OnAllow,
    /// Always: when the policy denies the call and when it allows it.
    OnDenyAndAllow,
}

impl AuditCondition {
    /// Whether a call with this decision is logged.
    pub(crate) fn holds(self, authorized: bool) -> bool {
        match self {
            AuditCondition::None => false,
            AuditCondition::OnDeny => !authorized,
            AuditCondition::OnAllow => authorized,
            AuditCondition::OnDenyAndAllow => true,
        }
    }

    /// The condition named as in gRFC A59's JSON (`ON_DENY`, ...).
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "NONE" => AuditCondition::None,
            "ON_DENY" => AuditCondition::OnDeny,
            "ON_ALLOW" => AuditCondition::OnAllow,
            "ON_DENY_AND_ALLOW" => AuditCondition::OnDenyAndAllow,
            _ => return None,
        })
    }
}

/// What an audit logger is told about one authorization decision. It
/// borrows from the call: copy what you keep.
#[derive(Debug, Clone, Copy)]
pub struct AuditContext<'a> {
    pub(crate) rpc_method: &'a str,
    pub(crate) principal: Option<&'a str>,
    pub(crate) policy_name: &'a str,
    pub(crate) matched_rule: Option<&'a str>,
    pub(crate) authorized: bool,
}

impl AuditContext<'_> {
    /// The method called: `/package.Service/Method`.
    pub fn rpc_method(&self) -> &str {
        self.rpc_method
    }

    /// The client's SPIFFE ID: the URI SAN of its TLS certificate when the
    /// certificate has exactly one URI SAN and it is a `spiffe://` URI, as
    /// in gRPC C++. `None` otherwise (C++ gives `""`).
    pub fn principal(&self) -> Option<&str> {
        self.principal
    }

    /// The name of the policy that decided.
    pub fn policy_name(&self) -> &str {
        self.policy_name
    }

    /// The rule that matched; `None` when the call was denied because no
    /// allow rule matched (C++ gives `""`).
    pub fn matched_rule(&self) -> Option<&str> {
        self.matched_rule
    }

    /// Whether the policy allowed the call.
    pub fn is_authorized(&self) -> bool {
        self.authorized
    }
}

/// Logs authorization decisions (gRFC A59).
///
/// [`log`](Self::log) runs synchronously on the call's path, before the
/// call goes on or fails, and returns nothing: the decision stands whatever
/// it does. It must not block. Hand slow work to another task or thread.
/// Loggers are `Send + Sync` because a policy is shared by every slot.
pub trait AuditLogger: Send + Sync + 'static {
    /// Logs one decision.
    fn log(&self, context: &AuditContext<'_>);
}

impl<L: AuditLogger + ?Sized> AuditLogger for Arc<L> {
    fn log(&self, context: &AuditContext<'_>) {
        (**self).log(context);
    }
}

/// The built-in audit logger, `stdout_logger` in a JSON policy: one JSON
/// line per decision on standard output, in gRFC A59's format.
///
/// ```text
/// {"grpc_audit_log":{"timestamp":"2026-12-20T10:00:00.123456789Z","rpc_method":"/pkg.Service/Foo","principal":"spiffe://foo/user1","policy_name":"example","matched_rule":"admins","authorized":true}}
/// ```
///
/// The timestamp is when the logger ran, in UTC (RFC 3339, nanoseconds). A
/// missing principal or rule is `""`, as in C++. Strings are escaped as
/// JSON strings.
#[derive(Debug, Clone, Copy, Default)]
pub struct StdoutAuditLogger;

impl StdoutAuditLogger {
    /// The line logged for `context` at `now`, with its newline.
    fn line(context: &AuditContext<'_>, now: SystemTime) -> String {
        // In A59's (and C++'s) field order; a JSON map would sort them.
        let string = |s: &str| Value::from(s).to_string();
        format!(
            "{{\"grpc_audit_log\":{{\"timestamp\":\"{}\",\"rpc_method\":{},\"principal\":{},\
             \"policy_name\":{},\"matched_rule\":{},\"authorized\":{}}}}}\n",
            rfc3339(now),
            string(context.rpc_method),
            string(context.principal.unwrap_or("")),
            string(context.policy_name),
            string(context.matched_rule.unwrap_or("")),
            context.authorized,
        )
    }
}

impl AuditLogger for StdoutAuditLogger {
    fn log(&self, context: &AuditContext<'_>) {
        let line = Self::line(context, crate::rt::system_time());
        // One write of the whole line, so lines from several slots don't
        // interleave. Nothing to do if stdout is gone.
        let _ = std::io::stdout().lock().write_all(line.as_bytes());
    }
}

/// `time` in RFC 3339, UTC, with nanoseconds: `2006-01-02T15:04:05.999999999Z`.
fn rfc3339(time: SystemTime) -> String {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs();
    let (days, rem) = (secs / 86_400, secs % 86_400);
    let (y, m, d) = civil_from_days(days as i64);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:09}Z",
        rem / 3600,
        rem / 60 % 60,
        rem % 60,
        since.subsec_nanos()
    )
}

/// The proleptic Gregorian date `days` after 1970-01-01 (Howard Hinnant's
/// `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

/// Builds audit loggers of one type from their JSON config (gRFC A59).
///
/// Register one with [`register_audit_logger_factory`]; a JSON policy's
/// `audit_loggers` entry with the factory's [`name`](Self::name) then uses
/// it, and so does an xDS RBAC filter's logger in a `TypedStruct` whose
/// type URL ends in that name.
pub trait AuditLoggerFactory: Send + Sync + 'static {
    /// The logger type, as JSON policies name it (`stdout_logger`, ...).
    fn name(&self) -> &str;

    /// A logger for `config` (`{}` when the policy gives none).
    ///
    /// # Errors
    ///
    /// When `config` is invalid. That makes the policy invalid, even when
    /// it marks the logger `is_optional` (gRFC A59).
    fn create(
        &self,
        config: &Map<String, Value>,
    ) -> Result<Arc<dyn AuditLogger>, Box<dyn StdError + Send + Sync>>;
}

/// Builds [`StdoutAuditLogger`]s.
struct StdoutFactory;

impl AuditLoggerFactory for StdoutFactory {
    fn name(&self) -> &str {
        "stdout_logger"
    }

    fn create(
        &self,
        _config: &Map<String, Value>,
    ) -> Result<Arc<dyn AuditLogger>, Box<dyn StdError + Send + Sync>> {
        // C++ defines no config fields and ignores any it is given.
        Ok(Arc::new(StdoutAuditLogger))
    }
}

type Registry = RwLock<HashMap<String, Arc<dyn AuditLoggerFactory>>>;

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let stdout: Arc<dyn AuditLoggerFactory> = Arc::new(StdoutFactory);
        RwLock::new(HashMap::from([(stdout.name().to_owned(), stdout)]))
    })
}

/// Makes `factory` available to every policy parsed after this call, in
/// the whole process, under its [`name`](AuditLoggerFactory::name) (C++
/// `RegisterAuditLoggerFactory`). A factory registered under the same name
/// earlier, `stdout_logger` included, is replaced. Policies already parsed
/// keep the loggers they have.
pub fn register_audit_logger_factory(factory: impl AuditLoggerFactory) {
    let name = factory.name().to_owned();
    registry()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(name, Arc::new(factory));
}

/// A logger from the registered factory `name`, for `config`. `Ok(None)`
/// when no factory has that name: the caller decides whether that's fine
/// (an optional logger) or an error.
///
/// # Errors
///
/// [`PolicyError`] when the factory refuses `config`.
pub fn create_audit_logger(
    name: &str,
    config: &Map<String, Value>,
) -> Result<Option<Arc<dyn AuditLogger>>, PolicyError> {
    let factory = registry()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(name)
        .cloned();
    let Some(factory) = factory else {
        return Ok(None);
    };
    match factory.create(config) {
        Ok(logger) => Ok(Some(logger)),
        Err(error) => Err(PolicyError::Invalid(format!(
            "the audit logger \"{name}\" refused its config: {error}"
        ))),
    }
}

/// The loggers of a policy, as it keeps them.
#[derive(Clone, Default)]
pub(crate) struct Loggers(pub(crate) Vec<Arc<dyn AuditLogger>>);

impl fmt::Debug for Loggers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} audit logger(s)", self.0.len())
    }
}

#[cfg(test)]
mod tests;
