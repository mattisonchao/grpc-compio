//! The policy's config: `{"childPolicy": [...], "serviceName": "..."}`, as
//! gRPC C++ and Go take it.

use std::rc::Rc;

use grpc_compio::client::lb::FieldErrors;
use serde_json::{Map, Value};

/// How the policy spreads calls over the balancer's backends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildPolicy {
    /// Each backend entry of the server list in turn (the default).
    RoundRobin,
    /// The first backend that connects.
    PickFirst,
}

impl ChildPolicy {
    /// Its `loadBalancingConfig` list.
    pub(crate) fn json(self) -> Value {
        match self {
            ChildPolicy::RoundRobin => serde_json::json!([{ "round_robin": {} }]),
            ChildPolicy::PickFirst => serde_json::json!([{ "pick_first": {} }]),
        }
    }
}

/// A parsed config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Parsed {
    pub(crate) child_policy: ChildPolicy,
    /// The name sent to the balancer, when the config gives one.
    pub(crate) service_name: Option<Rc<str>>,
}

/// Parses the policy's config object, adding an error per invalid field
/// under `path`. `childPolicy` takes the first of `round_robin` and
/// `pick_first` it lists and skips other policies, as gRPC Go does; with
/// neither, round_robin.
pub(crate) fn parse(
    config: &Map<String, Value>,
    path: &str,
    errors: &mut FieldErrors,
) -> Option<Parsed> {
    let mut parsed = Parsed {
        child_policy: ChildPolicy::RoundRobin,
        service_name: None,
    };
    let before = errors.iter().count();
    match config.get("childPolicy") {
        None | Some(Value::Null) => {}
        Some(Value::Array(list)) => {
            let field = FieldErrors::field(path, "childPolicy");
            for entry in list {
                let Some(object) = entry.as_object().filter(|o| o.len() == 1) else {
                    errors.add(&field, "each entry must be an object with one policy");
                    break;
                };
                match object.keys().next().map(String::as_str) {
                    Some("round_robin") => {}
                    Some("pick_first") => parsed.child_policy = ChildPolicy::PickFirst,
                    _ => continue,
                }
                break;
            }
        }
        Some(_) => errors.add(&FieldErrors::field(path, "childPolicy"), "must be a list"),
    }
    match config.get("serviceName") {
        None | Some(Value::Null) => {}
        Some(Value::String(name)) => parsed.service_name = Some(name.as_str().into()),
        Some(_) => errors.add(&FieldErrors::field(path, "serviceName"), "must be a string"),
    }
    (errors.iter().count() == before).then_some(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(json: &str) -> Result<Parsed, Vec<(String, String)>> {
        let Value::Object(config) = serde_json::from_str(json).unwrap() else {
            panic!("an object");
        };
        let mut errors = FieldErrors::default();
        parse(&config, "grpclb", &mut errors).ok_or_else(|| {
            errors
                .iter()
                .map(|(f, e)| (f.to_owned(), e.to_owned()))
                .collect()
        })
    }

    #[test]
    fn defaults_to_round_robin_and_no_service_name() {
        let p = parsed("{}").unwrap();
        assert_eq!(p.child_policy, ChildPolicy::RoundRobin);
        assert_eq!(p.service_name, None);
        assert_eq!(
            parsed(r#"{"childPolicy": null, "serviceName": null}"#).unwrap(),
            p
        );
    }

    #[test]
    fn takes_the_first_supported_child_policy() {
        let p = parsed(r#"{"childPolicy": [{"weird": {}}, {"pick_first": {}}, {"round_robin": {}}], "serviceName": "svc"}"#)
            .unwrap();
        assert_eq!(p.child_policy, ChildPolicy::PickFirst);
        assert_eq!(p.service_name.as_deref(), Some("svc"));
        let p = parsed(r#"{"childPolicy": [{"round_robin": {}}, {"pick_first": {}}]}"#).unwrap();
        assert_eq!(p.child_policy, ChildPolicy::RoundRobin);
        let p = parsed(r#"{"childPolicy": [{"weird": {}}]}"#).unwrap();
        assert_eq!(p.child_policy, ChildPolicy::RoundRobin);
    }

    #[test]
    fn rejects_fields_of_the_wrong_type() {
        assert_eq!(
            parsed(r#"{"childPolicy": {}, "serviceName": 3}"#).unwrap_err(),
            [
                ("grpclb.childPolicy".to_owned(), "must be a list".to_owned()),
                (
                    "grpclb.serviceName".to_owned(),
                    "must be a string".to_owned()
                ),
            ]
        );
        assert_eq!(
            parsed(r#"{"childPolicy": [{"a": {}, "b": {}}]}"#).unwrap_err(),
            [(
                "grpclb.childPolicy".to_owned(),
                "each entry must be an object with one policy".to_owned()
            )]
        );
    }

    #[test]
    fn child_policy_lists() {
        assert_eq!(
            ChildPolicy::RoundRobin.json().to_string(),
            r#"[{"round_robin":{}}]"#
        );
        assert_eq!(
            ChildPolicy::PickFirst.json().to_string(),
            r#"[{"pick_first":{}}]"#
        );
    }
}
