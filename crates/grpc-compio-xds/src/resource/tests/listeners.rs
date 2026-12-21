use prost::Message;

use super::super::DecodeContext;
use super::super::listener::tests::{hcm_rds, listener_pb, router};
use super::super::listener::*;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;

/// A filter found by config discovery is skipped when optional and
/// rejected otherwise.
#[test]
fn config_discovery_filters() {
    let check = |optional: bool| {
        let mut hcm = hcm_rds("r");
        hcm.http_filters.insert(
            0,
            hcm_pb::HttpFilter {
                name: "discovered".into(),
                config_type: Some(hcm_pb::http_filter::ConfigType::ConfigDiscovery(
                    Default::default(),
                )),
                is_optional: optional,
                ..Default::default()
            },
        );
        let bytes = listener_pb("l", &hcm).encode_to_vec();
        decode(&bytes, &DecodeContext::default()).unwrap().1
    };
    let l = check(true).unwrap();
    assert_eq!(l.http_connection_manager.http_filters.len(), 1);
    assert_eq!(
        l.http_connection_manager.http_filters[0].name,
        router().name
    );
    let err = check(false).unwrap_err();
    assert!(
        err.message()
            .contains("http_filters[0] \"discovered\": config_discovery is not supported"),
        "{err}"
    );
}
