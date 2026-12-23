use std::rc::Rc;

use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::Registry;
use serde_json::{Map, Value};

use super::cluster_impl::LoadStore;
use super::{cds, cluster_impl, cluster_manager, override_host};

/// grpc-compio's policies plus the xDS ones. Load reports of clusters that
/// report load go to `loads`.
pub fn registry(loads: Rc<LoadStore>) -> Registry {
    let mut r = Registry::default();
    r.register(cluster_manager::Builder);
    r.register(cds::Builder);
    r.register(cluster_impl::Builder { loads });
    r.register(override_host::Builder);
    r
}

/// Reads a `loadBalancingConfig` child list under `key` of `config`.
pub(super) fn child_policy(
    config: &Map<String, Value>,
    key: &str,
    path: &str,
    registry: &Registry,
    errors: &mut FieldErrors,
) -> Option<Rc<dyn grpc_compio::client::__internal::LbConfig>> {
    let field = FieldErrors::field(path, key);
    match config.get(key) {
        Some(list) => registry.parse_list(list, &field, errors),
        None => {
            errors.add(&field, "is required");
            None
        }
    }
}

pub(super) fn string_field(
    config: &Map<String, Value>,
    key: &str,
    path: &str,
    errors: &mut FieldErrors,
) -> Option<String> {
    let field = FieldErrors::field(path, key);
    match config.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            errors.add(&field, "must be a string");
            None
        }
        None => {
            errors.add(&field, "is required");
            None
        }
    }
}
