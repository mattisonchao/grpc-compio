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
fn status_names() {
    assert_eq!(
        status(Code::DeadlineExceeded).value.as_str(),
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(code_name(Code::Ok), "OK");
    assert_eq!(code_name(Code::Unauthenticated), "UNAUTHENTICATED");
}
