use std::time::Duration;

use super::*;

fn cookie() -> SessionCookie {
    SessionCookie {
        name: "grpc-session".into(),
        path: "/".into(),
        ttl: Some(Duration::from_secs(60)),
    }
}

fn header(addr: &str, cluster: Option<&str>) -> String {
    let text = match cluster {
        Some(c) => format!("{addr};{c}"),
        None => addr.to_owned(),
    };
    format!("grpc-session={}", STANDARD.encode(text))
}

const A: &str = "10.0.0.1:80";
const B: &str = "10.0.0.2:80";

#[test]
fn a_first_call_has_no_host_and_sets_a_cookie() {
    let call = SessionCall::start(&cookie(), "c1", []);
    assert_eq!(call.override_host(), None);
    let set = call.set_cookie(&[A.parse().unwrap()]).unwrap();
    let value = set.split(';').next().unwrap();
    let next = SessionCall::start(&cookie(), "c1", [value]);
    assert_eq!(next.override_host(), Some(OverrideHost(A.into())));
    // The same endpoint answers: no new cookie.
    assert_eq!(next.set_cookie(&[A.parse().unwrap()]), None);
}

#[test]
fn another_endpoint_answering_moves_the_session() {
    let h = header(A, Some("c1"));
    let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
    assert_eq!(call.override_host(), Some(OverrideHost(A.into())));
    let set = call.set_cookie(&[B.parse().unwrap()]).unwrap();
    let moved = SessionCall::start(&cookie(), "c1", [set.split(';').next().unwrap()]);
    assert_eq!(moved.override_host(), Some(OverrideHost(B.into())));
}

#[test]
fn a_cookie_of_another_cluster_is_ignored_and_replaced() {
    let h = header(A, Some("c2"));
    let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
    assert_eq!(call.override_host(), None);
    let set = call.set_cookie(&[A.parse().unwrap()]).unwrap();
    let s = from_request([set.split(';').next().unwrap()], "grpc-session").unwrap();
    assert_eq!(s.cluster, "c1");
}

#[test]
fn a_cookie_without_a_cluster_still_applies_and_gains_one() {
    let h = header(A, None);
    let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
    assert_eq!(call.override_host(), Some(OverrideHost(A.into())));
    // Rewritten with the cluster (gRFC A60).
    assert!(call.set_cookie(&[A.parse().unwrap()]).is_some());
}

#[test]
fn an_endpoint_with_two_addresses_keeps_its_session_when_one_goes() {
    let both: Vec<SocketAddr> = vec![A.parse().unwrap(), B.parse().unwrap()];
    let h = header(&format!("{A},{B}"), Some("c1"));
    let call = SessionCall::start(&cookie(), "c1", [h.as_str()]);
    assert_eq!(call.override_host(), Some(OverrideHost(format!("{A},{B}"))));
    assert_eq!(call.set_cookie(&both), None);
    // B left the endpoint: the picker still finds it at A, and the
    // cookie is rewritten with what is left.
    let set = call.set_cookie(&both[..1]).unwrap();
    let s = from_request([set.split(';').next().unwrap()], "grpc-session").unwrap();
    assert_eq!(s.addresses, &both[..1]);
}
