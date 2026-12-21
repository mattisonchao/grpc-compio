//! Audit logging (gRFC A59): loggers from the registry, the guard, and loggers that are refused.

#[allow(clippy::wildcard_imports)]
use super::*;

use grpc_compio::authz::{AuditContext, AuditLoggerFactory, register_audit_logger_factory};
use std::sync::Mutex;

type Seen = Arc<Mutex<Vec<(String, Option<String>, bool, String)>>>;

/// Records each decision with its config's `tag`.
struct Tagged(Seen, String);

impl AuditLogger for Tagged {
    fn log(&self, c: &AuditContext<'_>) {
        self.0.lock().unwrap().push((
            c.rpc_method().to_owned(),
            c.matched_rule().map(str::to_owned),
            c.is_authorized(),
            self.1.clone(),
        ));
    }
}

/// Builds `Tagged` loggers; a config without a string `tag` is refused.
struct TaggedFactory(Seen, &'static str);

impl AuditLoggerFactory for TaggedFactory {
    fn name(&self) -> &str {
        self.1
    }

    fn create(
        &self,
        config: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Arc<dyn AuditLogger>, Box<dyn std::error::Error + Send + Sync>> {
        match config.get("tag") {
            Some(serde_json::Value::String(tag)) => {
                Ok(Arc::new(Tagged(self.0.clone(), tag.clone())))
            }
            _ => Err("no tag".into()),
        }
    }
}

fn tag_struct(tag: Option<&str>) -> Option<prost_types::Struct> {
    Some(prost_types::Struct {
        fields: tag
            .map(|tag| {
                (
                    "tag".to_owned(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue(tag.into())),
                    },
                )
            })
            .into_iter()
            .collect(),
    })
}

fn logger(
    any: prost_types::Any,
    optional: bool,
) -> rbac_pb::rbac::audit_logging_options::AuditLoggerConfig {
    rbac_pb::rbac::audit_logging_options::AuditLoggerConfig {
        audit_logger: Some(core_pb::TypedExtensionConfig {
            name: "logger".into(),
            typed_config: Some(any),
        }),
        is_optional: optional,
    }
}

fn xds_struct(type_name: &str, tag: Option<&str>) -> prost_types::Any {
    crate::resource::testutil::any(
        "xds.type.v3.TypedStruct",
        &xds_type::TypedStruct {
            type_url: format!("type.googleapis.com/{type_name}"),
            value: tag_struct(tag),
        },
    )
}

fn udpa_struct(type_name: &str, tag: Option<&str>) -> prost_types::Any {
    crate::resource::testutil::any(
        "udpa.type.v1.TypedStruct",
        &udpa_type::TypedStruct {
            type_url: format!("type.googleapis.com/{type_name}"),
            value: tag_struct(tag),
        },
    )
}

fn stdout() -> prost_types::Any {
    prost_types::Any {
        type_url: format!("type.googleapis.com/{STDOUT_AUDIT_LOG_TYPE}"),
        value: Vec::new(),
    }
}

fn audited(
    action: rbac_pb::rbac::Action,
    condition: i32,
    loggers: Vec<rbac_pb::rbac::audit_logging_options::AuditLoggerConfig>,
) -> VResult<RbacConfig> {
    audited_with(action, condition, loggers, &Experiments::all())
}

fn audited_with(
    action: rbac_pb::rbac::Action,
    condition: i32,
    loggers: Vec<rbac_pb::rbac::audit_logging_options::AuditLoggerConfig>,
    experiments: &Experiments,
) -> VResult<RbacConfig> {
    let bytes = filter_pb::Rbac {
        rules: Some(rbac_pb::Rbac {
            action: action as i32,
            policies: [(
                "p".to_owned(),
                policy(vec![path_perm("/a.S/Hit")], vec![any_principal()]),
            )]
            .into(),
            audit_logging_options: Some(rbac_pb::rbac::AuditLoggingOptions {
                audit_condition: condition,
                logger_configs: loggers,
            }),
        }),
        ..Default::default()
    }
    .encode_to_vec();
    super::super::validate_filter(&bytes, "authz", experiments)
}

const ON_DENY_AND_ALLOW: i32 = 3;

/// TypedStruct loggers come from the registry with their struct as
/// config; StdoutAuditLog is the built-in stdout logger. A DENY config's
/// "the rest is allowed" names no rule.
#[test]
fn audit_loggers_from_the_registry() {
    use rbac_pb::rbac::Action;
    let seen = Seen::default();
    register_audit_logger_factory(TaggedFactory(seen.clone(), "xds_rbac_tests.Tagged"));
    let take = || std::mem::take(&mut *seen.lock().unwrap());

    let deny = audited(
        Action::Deny,
        ON_DENY_AND_ALLOW,
        vec![
            logger(xds_struct("xds_rbac_tests.Tagged", Some("xds")), false),
            logger(udpa_struct("xds_rbac_tests.Tagged", Some("udpa")), false),
            logger(stdout(), false),
        ],
    )
    .unwrap();
    assert!(!allowed(&deny, "/a.S/Hit", &[]));
    assert!(allowed(&deny, "/a.S/Miss", &[]));
    let hit = |tag: &str| {
        (
            "/a.S/Hit".to_owned(),
            Some("p".to_owned()),
            false,
            tag.to_owned(),
        )
    };
    let miss = |tag: &str| ("/a.S/Miss".to_owned(), None, true, tag.to_owned());
    assert_eq!(take(), [hit("xds"), hit("udpa"), miss("xds"), miss("udpa")]);

    // ON_ALLOW on an ALLOW config: only what a policy matches.
    let allow = audited(
        Action::Allow,
        2,
        vec![logger(
            xds_struct("xds_rbac_tests.Tagged", Some("a")),
            false,
        )],
    )
    .unwrap();
    assert!(allowed(&allow, "/a.S/Hit", &[]));
    assert!(!allowed(&allow, "/a.S/Miss", &[]));
    assert_eq!(
        take(),
        [(
            "/a.S/Hit".to_owned(),
            Some("p".to_owned()),
            true,
            "a".to_owned()
        )]
    );

    // NONE, and ON_DENY.
    let none = audited(
        Action::Allow,
        0,
        vec![logger(
            xds_struct("xds_rbac_tests.Tagged", Some("n")),
            false,
        )],
    )
    .unwrap();
    assert!(allowed(&none, "/a.S/Hit", &[]));
    assert!(!allowed(&none, "/a.S/Miss", &[]));
    let on_deny = audited(
        Action::Allow,
        1,
        vec![logger(
            xds_struct("xds_rbac_tests.Tagged", Some("d")),
            false,
        )],
    )
    .unwrap();
    assert!(allowed(&on_deny, "/a.S/Hit", &[]));
    assert!(!allowed(&on_deny, "/a.S/Miss", &[]));
    assert_eq!(
        take(),
        [("/a.S/Miss".to_owned(), None, false, "d".to_owned())]
    );
}

/// Without GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING the options are
/// ignored, as in C++: nothing logs, and loggers that would be refused
/// aren't even looked at.
#[test]
fn audit_logging_needs_its_guard() {
    use rbac_pb::rbac::Action;
    let seen = Seen::default();
    register_audit_logger_factory(TaggedFactory(seen.clone(), "xds_rbac_tests.Guarded"));
    let off = Experiments::default();
    let config = audited_with(
        Action::Allow,
        ON_DENY_AND_ALLOW,
        vec![logger(
            xds_struct("xds_rbac_tests.Guarded", Some("g")),
            false,
        )],
        &off,
    )
    .unwrap();
    assert!(allowed(&config, "/a.S/Hit", &[]));
    assert!(!allowed(&config, "/a.S/Miss", &[]));
    assert!(seen.lock().unwrap().is_empty());
    let unknown = logger(xds_struct("xds_rbac_tests.Nowhere", None), false);
    assert!(audited_with(Action::Allow, 9, vec![unknown], &off).is_ok());
}

/// Unsupported loggers: skipped when optional, refused otherwise. A
/// config the factory refuses is refused even when optional.
#[test]
fn unsupported_audit_loggers() {
    use rbac_pb::rbac::Action;
    register_audit_logger_factory(TaggedFactory(Seen::default(), "xds_rbac_tests.Picky"));
    let refused = |loggers, condition| match audited(Action::Allow, condition, loggers) {
        Ok(_) => panic!("accepted"),
        Err(e) => e.to_string(),
    };
    let other = || {
        crate::resource::testutil::any("google.protobuf.Struct", &prost_types::Struct::default())
    };
    // Skipped when optional.
    for any in [
        other(),
        xds_struct("xds_rbac_tests.Unknown", None),
        udpa_struct("xds_rbac_tests.Unknown", None),
    ] {
        audited(Action::Allow, ON_DENY_AND_ALLOW, vec![logger(any, true)]).unwrap();
    }
    let message = refused(vec![logger(other(), false)], ON_DENY_AND_ALLOW);
    assert!(
        message.contains("unsupported audit logger type google.protobuf.Struct"),
        "{message}"
    );
    let message = refused(
        vec![logger(xds_struct("xds_rbac_tests.Unknown", None), false)],
        ON_DENY_AND_ALLOW,
    );
    assert!(
        message.contains("unsupported audit logger type xds_rbac_tests.Unknown"),
        "{message}"
    );
    let message = refused(
        vec![logger(xds_struct("xds_rbac_tests.Picky", None), true)],
        ON_DENY_AND_ALLOW,
    );
    assert!(message.contains("refused its config: no tag"), "{message}");
    let message = refused(vec![], 9);
    assert!(message.contains("invalid audit condition 9"), "{message}");
    let no_config = rbac_pb::rbac::audit_logging_options::AuditLoggerConfig {
        audit_logger: Some(core_pb::TypedExtensionConfig::default()),
        is_optional: true,
    };
    let message = refused(vec![no_config], ON_DENY_AND_ALLOW);
    assert!(message.contains("no typed_config"), "{message}");
    let bad_struct = prost_types::Any {
        type_url: "type.googleapis.com/xds.type.v3.TypedStruct".into(),
        value: vec![0xff],
    };
    let message = refused(vec![logger(bad_struct, true)], ON_DENY_AND_ALLOW);
    assert!(message.contains("cannot decode TypedStruct"), "{message}");
}

#[test]
fn structs_become_json() {
    use prost_types::value::Kind;
    let value = |kind| prost_types::Value { kind: Some(kind) };
    let s = prost_types::Struct {
        fields: [
            ("n".to_owned(), value(Kind::NumberValue(1.5))),
            ("inf".to_owned(), value(Kind::NumberValue(f64::INFINITY))),
            ("s".to_owned(), value(Kind::StringValue("x".into()))),
            ("b".to_owned(), value(Kind::BoolValue(true))),
            ("null".to_owned(), value(Kind::NullValue(0))),
            ("unset".to_owned(), prost_types::Value { kind: None }),
            (
                "list".to_owned(),
                value(Kind::ListValue(prost_types::ListValue {
                    values: vec![value(Kind::StructValue(prost_types::Struct::default()))],
                })),
            ),
        ]
        .into(),
    };
    assert_eq!(
        serde_json::Value::Object(struct_json(&s)),
        serde_json::json!({
            "n": 1.5, "inf": null, "s": "x", "b": true, "null": null, "unset": null,
            "list": [{}]
        })
    );
}
