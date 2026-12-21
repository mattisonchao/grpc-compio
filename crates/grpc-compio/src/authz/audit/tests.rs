use std::sync::Mutex;
use std::time::Duration;

use super::*;

fn context<'a>(principal: Option<&'a str>, rule: Option<&'a str>) -> AuditContext<'a> {
    AuditContext {
        rpc_method: "/pkg.Service/Foo",
        principal,
        policy_name: "example",
        matched_rule: rule,
        authorized: rule.is_some(),
    }
}

#[test]
fn conditions_follow_a59() {
    use AuditCondition::*;
    for (condition, on_deny, on_allow) in [
        (None, false, false),
        (OnDeny, true, false),
        (OnAllow, false, true),
        (OnDenyAndAllow, true, true),
    ] {
        assert_eq!(condition.holds(false), on_deny, "{condition:?}");
        assert_eq!(condition.holds(true), on_allow, "{condition:?}");
    }
    assert_eq!(AuditCondition::default(), None);
    for (name, condition) in [
        ("NONE", None),
        ("ON_DENY", OnDeny),
        ("ON_ALLOW", OnAllow),
        ("ON_DENY_AND_ALLOW", OnDenyAndAllow),
    ] {
        assert_eq!(AuditCondition::from_name(name), Some(condition));
    }
    assert_eq!(AuditCondition::from_name("on_deny"), Option::None);
}

#[test]
fn context_accessors() {
    let c = context(Some("spiffe://foo/user1"), Some("admins"));
    assert_eq!(c.rpc_method(), "/pkg.Service/Foo");
    assert_eq!(c.principal(), Some("spiffe://foo/user1"));
    assert_eq!(c.policy_name(), "example");
    assert_eq!(c.matched_rule(), Some("admins"));
    assert!(c.is_authorized());
    let c = context(None, None);
    assert_eq!(
        (c.principal(), c.matched_rule(), c.is_authorized()),
        (None, None, false)
    );
}

#[test]
fn rfc3339_in_utc_with_nanoseconds() {
    assert_eq!(rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00.000000000Z");
    let t = UNIX_EPOCH + Duration::new(1_136_214_245, 999_999_999);
    assert_eq!(rfc3339(t), "2006-01-02T15:04:05.999999999Z");
    // A leap day, and the end of a century year that is a leap year.
    let t = UNIX_EPOCH + Duration::from_secs(951_782_400);
    assert_eq!(rfc3339(t), "2000-02-29T00:00:00.000000000Z");
    let t = UNIX_EPOCH + Duration::new(4_102_444_799, 1);
    assert_eq!(rfc3339(t), "2099-12-31T23:59:59.000000001Z");
    // Before the epoch: the epoch.
    let t = UNIX_EPOCH - Duration::from_secs(1);
    assert_eq!(rfc3339(t), "1970-01-01T00:00:00.000000000Z");
}

#[test]
fn stdout_line_is_a59s_format() {
    let t = UNIX_EPOCH + Duration::new(1_136_214_245, 999_999_999);
    assert_eq!(
        StdoutAuditLogger::line(&context(Some("spiffe://foo/user1"), Some("admins")), t),
        "{\"grpc_audit_log\":{\"timestamp\":\"2006-01-02T15:04:05.999999999Z\",\
         \"rpc_method\":\"/pkg.Service/Foo\",\"principal\":\"spiffe://foo/user1\",\
         \"policy_name\":\"example\",\"matched_rule\":\"admins\",\"authorized\":true}}\n"
    );
    // Missing values are "", and strings are escaped.
    let mut c = context(None, None);
    c.policy_name = "a\"b";
    let line = StdoutAuditLogger::line(&c, t);
    assert!(line.contains("\"principal\":\"\""), "{line}");
    assert!(line.contains("\"matched_rule\":\"\""), "{line}");
    assert!(line.contains("\"policy_name\":\"a\\\"b\""), "{line}");
    assert!(line.contains("\"authorized\":false"), "{line}");
    // Logging writes to stdout and returns.
    StdoutAuditLogger.log(&c);
}

/// Records the methods it is told about.
#[derive(Default)]
struct Recorder(Mutex<Vec<String>>);

impl AuditLogger for Recorder {
    fn log(&self, context: &AuditContext<'_>) {
        self.0.lock().unwrap().push(context.rpc_method().to_owned());
    }
}

#[test]
fn an_arc_is_a_logger() {
    let recorder = Arc::new(Recorder::default());
    let shared: Arc<dyn AuditLogger> = recorder.clone();
    shared.log(&context(None, None));
    Arc::clone(&recorder).log(&context(None, None));
    assert_eq!(recorder.0.lock().unwrap().len(), 2);
}

/// A factory whose loggers need `{"ok": true}`.
struct Picky(&'static str);

impl AuditLoggerFactory for Picky {
    fn name(&self) -> &str {
        self.0
    }

    fn create(
        &self,
        config: &Map<String, Value>,
    ) -> Result<Arc<dyn AuditLogger>, Box<dyn StdError + Send + Sync>> {
        match config.get("ok") {
            Some(Value::Bool(true)) => Ok(Arc::new(Recorder::default())),
            _ => Err("needs \"ok\": true".into()),
        }
    }
}

#[test]
fn the_registry_builds_loggers_by_name() {
    let empty = Map::new();
    assert!(
        create_audit_logger("stdout_logger", &empty)
            .unwrap()
            .is_some()
    );
    assert!(
        create_audit_logger("audit_tests_missing", &empty)
            .unwrap()
            .is_none()
    );

    register_audit_logger_factory(Picky("audit_tests_picky"));
    let mut ok = Map::new();
    ok.insert("ok".into(), Value::Bool(true));
    assert!(
        create_audit_logger("audit_tests_picky", &ok)
            .unwrap()
            .is_some()
    );
    let Err(error) = create_audit_logger("audit_tests_picky", &empty) else {
        panic!("the factory accepted an empty config");
    };
    assert_eq!(
        error.to_string(),
        "invalid authorization policy: the audit logger \"audit_tests_picky\" refused its \
         config: needs \"ok\": true"
    );
    // Registering the same name again replaces the factory.
    register_audit_logger_factory(Picky("audit_tests_picky"));
    assert!(
        create_audit_logger("audit_tests_picky", &ok)
            .unwrap()
            .is_some()
    );
}

#[test]
fn loggers_debug_counts_them() {
    let loggers = Loggers(vec![Arc::new(StdoutAuditLogger)]);
    assert_eq!(format!("{loggers:?}"), "1 audit logger(s)");
}

/// A factory that panics when dropped, if `panics`.
struct PanicsOnDrop {
    panics: bool,
}

impl AuditLoggerFactory for PanicsOnDrop {
    fn name(&self) -> &str {
        "audit_tests_panics_on_drop"
    }

    fn create(
        &self,
        _config: &Map<String, Value>,
    ) -> Result<Arc<dyn AuditLogger>, Box<dyn StdError + Send + Sync>> {
        Ok(Arc::new(StdoutAuditLogger))
    }
}

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        if self.panics {
            panic!("dropped");
        }
    }
}

/// A factory that panics when replaced poisons the registry's lock; the
/// registry keeps working.
#[test]
fn the_registry_survives_a_panicking_factory() {
    register_audit_logger_factory(PanicsOnDrop { panics: true });
    let replaced = std::panic::catch_unwind(|| {
        register_audit_logger_factory(PanicsOnDrop { panics: false });
    });
    assert!(replaced.is_err(), "the old factory's drop panicked");
    let empty = Map::new();
    assert!(
        create_audit_logger("audit_tests_panics_on_drop", &empty)
            .unwrap()
            .is_some()
    );
    register_audit_logger_factory(PanicsOnDrop { panics: false });
    assert!(
        create_audit_logger("stdout_logger", &empty)
            .unwrap()
            .is_some()
    );
}
