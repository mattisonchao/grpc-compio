//! The policy's config: `{"childPolicy": [...], "serviceName": "..."}`, as
//! gRPC C++ and Go take it.

use std::rc::Rc;

use grpc_compio::client::__internal::FieldErrors;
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
mod tests;
