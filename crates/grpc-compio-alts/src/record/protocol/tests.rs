use super::*;

#[test]
fn parses_the_handshaker_names() {
    for protocol in [RecordProtocol::Aes128Gcm, RecordProtocol::Aes128GcmRekey] {
        assert_eq!(protocol.name().parse::<RecordProtocol>(), Ok(protocol));
    }
    let err = "ALTSRP_GCM_AES256".parse::<RecordProtocol>().unwrap_err();
    assert_eq!(
        err,
        RecordError::UnknownProtocol("ALTSRP_GCM_AES256".into())
    );
    assert_eq!(
        err.to_string(),
        "unsupported ALTS record protocol \"ALTSRP_GCM_AES256\""
    );
}

#[test]
fn sides_are_each_others_peer() {
    assert_eq!(Side::Client.peer(), Side::Server);
    assert_eq!(Side::Server.peer(), Side::Client);
}
