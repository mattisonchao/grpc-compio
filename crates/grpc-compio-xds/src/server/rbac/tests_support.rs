use super::*;

/// A DENY config for these paths.
pub(crate) fn deny(paths: &[&str]) -> RbacConfig {
    let rules = crate::server::listener::tests::rbac_rules(true, paths);
    let bytes = filter_pb::Rbac {
        rules: Some(rules),
        ..Default::default()
    }
    .encode_to_vec();
    validate_filter(&bytes, "authz", &Experiments::default()).unwrap()
}
