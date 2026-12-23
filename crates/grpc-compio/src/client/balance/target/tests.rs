use super::*;

#[test]
fn a_given_endpoint_is_named_by_its_insert() {
    let endpoint = Endpoint::from_static("http://10.0.0.1:50051");
    let first = GivenEndpoint::new(1, endpoint.clone());
    let again = GivenEndpoint::new(1, Endpoint::from_static("http://10.0.0.2:50051"));
    let second = GivenEndpoint::new(2, endpoint);
    // The insert's id decides, not the endpoint.
    assert_eq!(first, again);
    assert_ne!(first, second);
    let debug = format!("{first:?}");
    assert!(debug.contains("id: 1"), "{debug}");
    assert!(debug.contains("10.0.0.1:50051"), "{debug}");
    let target = Target::Given(second);
    assert_eq!(target.hash_key(), "http://10.0.0.1:50051/");
    assert_eq!(target.identity(), target);
}
