use super::*;
use crate::pb::identity::IdentityOneof;
use crate::pb::rpc_protocol_versions::Version;

fn identity(account: &str) -> pb::Identity {
    pb::Identity {
        identity_oneof: Some(IdentityOneof::ServiceAccount(account.to_owned())),
        ..pb::Identity::default()
    }
}

#[test]
fn the_context_says_what_the_handshake_found() {
    let versions = pb::RpcProtocolVersions {
        max_rpc_version: Some(Version { major: 2, minor: 1 }),
        min_rpc_version: Some(Version { major: 2, minor: 1 }),
    };
    let result = HandshakeResult {
        record_protocol: "ALTSRP_GCM_AES128".to_owned(),
        key_data: vec![0; 44],
        peer_identity: identity("peer@example.iam.gserviceaccount.com"),
        local_identity: identity("me@example.iam.gserviceaccount.com"),
        peer_rpc_versions: versions,
        application_protocol: "grpc".to_owned(),
        max_frame_size: None,
        leftover: bytes::Bytes::new(),
        peer_attributes: HashMap::from([("zone".to_owned(), "us-east1-b".to_owned())]),
    };
    let context = AltsContext::of(&result);
    assert_eq!(context.application_protocol(), "grpc");
    assert_eq!(context.record_protocol(), "ALTSRP_GCM_AES128");
    assert_eq!(context.protection(), Protection::Privacy);
    #[allow(deprecated)]
    let old = context.security_level();
    assert_eq!(old, Protection::Privacy);
    assert_eq!(
        context.peer_service_account(),
        "peer@example.iam.gserviceaccount.com"
    );
    assert_eq!(
        context.local_service_account(),
        "me@example.iam.gserviceaccount.com"
    );
    assert_eq!(context.peer_rpc_versions(), &versions);
    assert_eq!(context.peer_attribute("zone"), Some("us-east1-b"));
    assert_eq!(context.peer_attribute("region"), None);
    assert_eq!(
        context.peer_attributes().collect::<Vec<_>>(),
        [("zone", "us-east1-b")]
    );
    let proto = context.to_proto();
    assert_eq!(proto.peer_service_account, context.peer_service_account());
    assert_eq!(proto.peer_attributes.len(), 1);

    let request = grpc_compio::Request::new(());
    assert!(AltsContext::from_request(&request).is_none());
    let mut request = grpc_compio::Request::new(());
    request.extensions_mut().insert(context.clone());
    assert_eq!(AltsContext::from_request(&request), Some(&context));
}
