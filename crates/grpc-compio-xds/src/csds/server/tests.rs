use super::*;
use crate::resource::ResourceType;

/// gRFC A88's error states reach CSDS as RECEIVED_ERROR and TIMEOUT,
/// with the error's details.
#[test]
fn error_states_map_to_their_csds_status() {
    for (status, expected) in [
        (
            ResourceStatus::ReceivedError,
            ClientResourceStatus::ReceivedError,
        ),
        (ResourceStatus::Timeout, ClientResourceStatus::Timeout),
    ] {
        let dump = ResourceDump {
            resource_type: ResourceType::Cluster,
            name: "c".into(),
            version: String::new(),
            status,
            raw: None,
            nack: Some(("why".into(), "2".into())),
        };
        let g = generic(dump, false);
        assert_eq!(g.client_status, expected as i32);
        let failure = g.error_state.expect("the error");
        assert_eq!((&*failure.details, &*failure.version_info), ("why", "2"));
        assert!(g.xds_config.is_none());
    }
}
