use super::*;

#[test]
fn google_machines_are_known_by_their_product_name() {
    assert!(is_google_product("Google Compute Engine\n"));
    assert!(is_google_product("Google"));
    assert!(!is_google_product("Standard PC (Q35 + ICH9, 2009)"));
}

#[test]
fn the_default_service_is_the_metadata_server_on_google_cloud_only() {
    let on = HandshakerService::Default.endpoint(|| true).unwrap();
    assert_eq!(
        on.uri().to_string(),
        "http://metadata.google.internal.:8080/"
    );
    let off = HandshakerService::Default.endpoint(|| false).unwrap_err();
    assert_eq!(off.kind(), io::ErrorKind::Unsupported);
}

#[test]
fn a_bad_address_is_an_error() {
    let error = HandshakerService::at("http://[::1").unwrap_err();
    assert!(error.to_string().contains("http://[::1"), "{error}");
    assert!(matches!(
        HandshakerService::at("127.0.0.1:8080"),
        Ok(HandshakerService::At(_))
    ));
}
