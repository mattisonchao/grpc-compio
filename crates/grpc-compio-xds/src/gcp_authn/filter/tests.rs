use grpc_compio::metadata::MetadataMap;

use super::*;

fn state() -> GcpAuthnState {
    GcpAuthnState::with_metadata_server(Uri::from_static("http://127.0.0.1:1"))
}

#[test]
fn credentials_are_kept_per_instance_and_audience() {
    let state = state();
    let a = state.credentials("gcp", 2, "https://a");
    assert_eq!(a.audience(), "https://a");
    state.credentials("gcp", 2, "https://b");
    state.credentials("other", 2, "https://a");
    assert_eq!(state.instances(), ["gcp", "other"]);
    // A smaller size from a config update drops the least recently used.
    state.credentials("gcp", 1, "https://b");
    let cache = state.caches.borrow()["gcp"].clone();
    assert_eq!(
        cache.borrow().audiences().collect::<Vec<_>>(),
        ["https://b"]
    );
    // Instances no longer configured go, nested ones with their composite.
    state.credentials("composite/inner", 1, "https://c");
    state.retain(&["gcp", "composite"]);
    assert_eq!(state.instances(), ["composite/inner", "gcp"]);
    state.retain(&["gcp"]);
    assert_eq!(state.instances(), ["gcp"]);
    assert!(format!("{state:?}").contains("instances: 1"));
    // Without a metadata server given, the default one.
    let default = GcpAuthnState::default();
    assert_eq!(
        default.credentials("gcp", 1, "https://d").audience(),
        "https://d"
    );
}

#[test]
fn the_filter_replaces_the_calls_credentials() {
    let filter = GcpAuthnFilter(state().credentials("gcp", 1, "https://a"));
    let mut call = filter.new_call("/a.S/M");
    let mut metadata = MetadataMap::new();
    let mut extensions = http::Extensions::new();
    extensions.insert(PerCallCredentials::new(
        grpc_compio::credentials::BearerToken::new("app").unwrap(),
    ));
    let start = call.start(&mut FilterRequest::new(
        "/a.S/M",
        &mut metadata,
        &mut extensions,
    ));
    assert!(start.outcome().is_ok());
    let attached = extensions.get::<PerCallCredentials>().expect("credentials");
    // Replaced, not added to: one set of credentials.
    assert_eq!(format!("{attached:?}"), "PerCallCredentials(1)");
}

#[test]
fn the_filter_attaches_credentials() {
    let filter = GcpAuthnFilter(state().credentials("gcp", 1, "https://a"));
    let mut metadata = MetadataMap::new();
    let mut extensions = http::Extensions::new();
    let mut call = filter.new_call("/a.S/M");
    call.start(&mut FilterRequest::new(
        "/a.S/M",
        &mut metadata,
        &mut extensions,
    ));
    assert!(extensions.get::<PerCallCredentials>().is_some());
}
