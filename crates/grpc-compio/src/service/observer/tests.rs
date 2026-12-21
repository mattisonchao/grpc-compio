use super::*;

#[test]
fn a_client_call_carries_its_telemetry_label() {
    let metadata = MetadataMap::new();
    let call = CallInfo::client("/s/m", None, &metadata, None, None);
    assert_eq!(call.telemetry_label(), None);
    let call = call.with_telemetry_label(Some("checkout"));
    assert_eq!(call.telemetry_label(), Some("checkout"));
    assert!(call.is_client());
}
