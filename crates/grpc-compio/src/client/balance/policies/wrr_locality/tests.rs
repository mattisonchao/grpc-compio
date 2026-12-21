use super::super::testing::{Harness, S, config_errors, endpoint};
use super::super::{Attributes, EndpointState};
use super::*;

const WL: &str = r#"[{"wrr_locality_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#;

fn in_locality(n: EndpointId, name: &str, weight: u32) -> EndpointState {
    EndpointState {
        attributes: Attributes::new().with(Locality::new(name, weight)),
        ..endpoint(n)
    }
}

#[test]
fn config_needs_a_child() {
    let e = config_errors(r#"[{"wrr_locality_experimental": {}}]"#);
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].wrr_locality_experimental.childPolicy"
    );
}

#[test]
fn spreads_by_locality_weight_then_by_child() {
    let mut h = Harness::new(WL);
    h.update(vec![
        in_locality(1, "a", 1),
        in_locality(2, "a", 1),
        in_locality(3, "b", 2),
        in_locality(4, "zero", 0),
    ])
    .unwrap();
    assert_eq!(h.connects(), [1, 2, 3]);
    h.ready([1, 2, 3, 4]);
    let s = h.spread(3000);
    assert!(!s.contains_key(&4));
    let a = s[&1] + s[&2];
    assert!((850..1150).contains(&a), "{s:?}");
    assert!((s[&1] as i64 - s[&2] as i64).abs() <= 1, "round_robin in a");
}

#[test]
fn endpoints_need_a_locality() {
    let mut h = Harness::new(WL);
    assert!(h.update(vec![endpoint(1)]).is_err());
    assert!(matches!(h.state(), S::Failure(_)));
}

#[test]
fn a_resolver_error_keeps_the_localities() {
    let mut h = Harness::new(WL);
    h.update(vec![in_locality(1, "a", 1)]).unwrap();
    h.ready([1]);
    h.update_with(Err(Status::unavailable("dns"))).unwrap();
    assert_eq!(h.picked(), 1);
}
