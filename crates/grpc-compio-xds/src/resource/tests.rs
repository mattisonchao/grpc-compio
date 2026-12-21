use std::time::Duration;

use super::*;
use crate::pb;

#[test]
fn type_urls_round_trip() {
    for t in ResourceType::ALL {
        assert_eq!(ResourceType::from_type_url(t.type_url()), Some(t));
    }
    assert_eq!(ResourceType::from_type_url("type.googleapis.com/x"), None);
    assert!(ResourceType::Listener.is_all_resources_required_in_sotw());
    assert!(ResourceType::Cluster.is_all_resources_required_in_sotw());
    assert!(!ResourceType::RouteConfiguration.is_all_resources_required_in_sotw());
    assert!(!ResourceType::ClusterLoadAssignment.is_all_resources_required_in_sotw());
    assert_eq!(ResourceType::Cluster.to_string(), "CDS");
}

#[test]
fn durations() {
    use testutil::dur;
    assert_eq!(duration(&dur(1, 5)).unwrap(), Duration::new(1, 5));
    assert!(duration(&dur(-1, 0)).is_err());
    assert!(duration(&dur(0, -1)).is_err());
    assert!(duration(&dur(0, 1_000_000_000)).is_err());
    assert!(duration(&dur(315_576_000_001, 0)).is_err());
}

#[test]
fn fractional_percents() {
    use pb::envoy::r#type::v3::FractionalPercent;
    let f = |numerator, denominator| {
        per_million(&FractionalPercent {
            numerator,
            denominator,
        })
    };
    assert_eq!(f(5, 0).unwrap(), 50_000);
    assert_eq!(f(5, 1).unwrap(), 500);
    assert_eq!(f(5, 2).unwrap(), 5);
    assert_eq!(f(500, 0).unwrap(), 1_000_000);
    assert_eq!(f(u32::MAX, 0).unwrap(), 1_000_000);
    assert!(f(1, 9).is_err());
}

#[test]
fn wrapped_resources_are_unwrapped() {
    let listener = pb::envoy::config::listener::v3::Listener {
        name: "l".into(),
        ..Default::default()
    };
    let inner = testutil::any("envoy.config.listener.v3.Listener", &listener);
    let wrapper = pb::envoy::service::discovery::v3::Resource {
        resource: Some(inner),
        name: "l".into(),
        ..Default::default()
    };
    let any = testutil::any("envoy.service.discovery.v3.Resource", &wrapper);
    let (name, res) = ResourceType::Listener
        .decode(&any, &DecodeContext::default())
        .unwrap();
    assert_eq!(name, "l");
    // No api_listener, so the named resource is rejected.
    assert!(res.is_err());

    let err = ResourceType::Cluster
        .decode(&any, &DecodeContext::default())
        .unwrap_err();
    assert!(err.message().contains("in a response for"), "{err}");
}

#[test]
fn resource_types_have_short_names() {
    let names: Vec<_> = ResourceType::ALL.iter().map(|t| t.to_string()).collect();
    assert_eq!(names, ["LDS", "RDS", "CDS", "EDS"]);
}

/// A `Resource` wrapper that can't be decoded, or wraps nothing, can't even
/// name its resource.
#[test]
fn broken_resource_wrappers_are_rejected() {
    let garbage = prost_types::Any {
        type_url: "type.googleapis.com/envoy.service.discovery.v3.Resource".into(),
        value: vec![0xff],
    };
    let empty = testutil::any(
        "envoy.service.discovery.v3.Resource",
        &pb::envoy::service::discovery::v3::Resource::default(),
    );
    let ctx = DecodeContext::default();
    testutil::expect_errors(vec![
        (
            "undecodable",
            ResourceType::Cluster.decode(&garbage, &ctx),
            "cannot decode Resource",
        ),
        (
            "empty",
            ResourceType::Cluster.decode(&empty, &ctx),
            "Resource has no resource",
        ),
    ]);
}

/// Both `TypedStruct` flavors name the wrapped type; a broken one is an
/// error.
#[test]
fn typed_structs_are_looked_through() {
    let udpa = testutil::any(
        "udpa.type.v1.TypedStruct",
        &pb::udpa::r#type::v1::TypedStruct {
            type_url: "type.googleapis.com/custom.Thing".into(),
            value: None,
        },
    );
    assert_eq!(
        extension_type(&udpa).unwrap(),
        ("custom.Thing".into(), None)
    );
    for flavor in ["xds.type.v3.TypedStruct", "udpa.type.v1.TypedStruct"] {
        let broken = prost_types::Any {
            type_url: format!("type.googleapis.com/{flavor}"),
            value: vec![0xff],
        };
        assert!(
            testutil::err_msg(extension_type(&broken)).contains("cannot decode TypedStruct"),
            "{flavor}"
        );
    }
}

mod clusters;
mod endpoints;
mod filters;
mod listeners;
mod matchers;
mod routes;
