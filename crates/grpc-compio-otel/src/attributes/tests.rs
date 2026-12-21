use super::*;

#[test]
fn targets_get_a_scheme() {
    assert_eq!(
        canonical_target("example.com:443".into()),
        "dns:///example.com:443"
    );
    assert_eq!(canonical_target("dns:///a:1".into()), "dns:///a:1");
    assert_eq!(canonical_target("http://a:1".into()), "http://a:1");
    assert_eq!(canonical_target("unix:/tmp/s".into()), "unix:/tmp/s");
    assert_eq!(canonical_target("unix:///tmp/s".into()), "unix:///tmp/s");
}

#[test]
fn method_names_are_capped() {
    let methods = Methods::default();
    assert_eq!(methods.get("/a.B/C").value.as_str(), "a.B/C");
    for i in 0..MAX_METHODS {
        methods.get(&format!("/s/m{i}"));
    }
    assert_eq!(methods.get("/s/new").value.as_str(), "other");
    assert_eq!(methods.get("/a.B/C").value.as_str(), "a.B/C");
}

#[test]
fn status_names() {
    assert_eq!(
        status(Code::DeadlineExceeded).value.as_str(),
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(code_name(Code::Ok), "OK");
    assert_eq!(code_name(Code::Unauthenticated), "UNAUTHENTICATED");
}
