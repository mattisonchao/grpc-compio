use super::*;

pub(crate) fn spec_bytes(lookup_service: &str) -> Vec<u8> {
    rls_pb::RouteLookupClusterSpecifier {
        route_lookup_config: Some(rls_pb::RouteLookupConfig {
            grpc_keybuilders: vec![rls_pb::GrpcKeyBuilder {
                names: vec![rls_pb::grpc_key_builder::Name {
                    service: "pkg.Svc".into(),
                    method: String::new(),
                }],
                headers: vec![rls_pb::NameMatcher {
                    key: "user".into(),
                    names: vec!["x-user".into()],
                    required_match: false,
                }],
                extra_keys: Some(rls_pb::grpc_key_builder::ExtraKeys {
                    host: "host".into(),
                    service: String::new(),
                    method: String::new(),
                }),
                constant_keys: [("k".to_owned(), "v".to_owned())].into(),
            }],
            lookup_service: lookup_service.into(),
            lookup_service_timeout: Some(prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
            max_age: Some(prost_types::Duration {
                seconds: 300,
                nanos: 0,
            }),
            cache_size_bytes: 1000,
            default_target: "fallback".into(),
            ..Default::default()
        }),
    }
    .encode_to_vec()
}

#[test]
fn config_json() {
    let v = route_lookup_config_json(&spec_bytes("rls.example.com:443")).unwrap();
    assert_eq!(
        v,
        json!({
            "grpcKeybuilders": [{
                "names": [{"service": "pkg.Svc", "method": ""}],
                "headers": [{"key": "user", "names": ["x-user"], "requiredMatch": false}],
                "extraKeys": {"host": "host", "service": "", "method": ""},
                "constantKeys": {"k": "v"},
            }],
            "lookupService": "rls.example.com:443",
            "lookupServiceTimeout": "2s",
            "maxAge": "300s",
            "cacheSizeBytes": "1000",
            "defaultTarget": "fallback",
        })
    );
    assert!(route_lookup_config_json(&[0xff]).is_err());
    let empty = rls_pb::RouteLookupClusterSpecifier::default().encode_to_vec();
    assert!(
        route_lookup_config_json(&empty)
            .unwrap_err()
            .contains("no route_lookup_config")
    );
}

/// Optional parts left out stay out; sub-second durations keep their
/// nanos; valid targets are listed.
#[test]
fn config_json_without_optional_parts() {
    let bytes = rls_pb::RouteLookupClusterSpecifier {
        route_lookup_config: Some(rls_pb::RouteLookupConfig {
            grpc_keybuilders: vec![rls_pb::GrpcKeyBuilder::default()],
            lookup_service: "rls:1".into(),
            stale_age: Some(prost_types::Duration {
                seconds: 1,
                nanos: 500_000_000,
            }),
            valid_targets: vec!["a".into(), "b".into()],
            ..Default::default()
        }),
    }
    .encode_to_vec();
    assert_eq!(
        route_lookup_config_json(&bytes).unwrap(),
        json!({
            "grpcKeybuilders": [{"names": [], "headers": []}],
            "lookupService": "rls:1",
            "staleAge": "1.500000000s",
            "cacheSizeBytes": "0",
            "validTargets": ["a", "b"],
        })
    );
}
