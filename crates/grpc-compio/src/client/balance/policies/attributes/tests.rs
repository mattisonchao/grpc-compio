use super::*;

#[test]
fn one_value_per_type() {
    let a = Attributes::new().with(5u32).with("x");
    let b = a.clone().with(7u32);
    assert_eq!(a.get::<u32>(), Some(&5));
    assert_eq!(b.get::<u32>(), Some(&7));
    assert_eq!(b.get::<&str>(), Some(&"x"));
    assert!(Attributes::new().is_empty());
    assert_eq!(format!("{b:?}"), "Attributes { len: 2 }");
}

#[test]
fn grpclb_balancers_keep_their_order() {
    let a = GrpclbBalancer::new("10.0.0.1:1234".parse().unwrap(), "lb1.example");
    let b = GrpclbBalancer::new("10.0.0.2:1234".parse().unwrap(), "lb2.example");
    let balancers = GrpclbBalancers::new([a.clone(), b.clone()]);
    assert_eq!(balancers.balancers, vec![a, b]);
    assert_eq!(&*balancers.balancers[1].name, "lb2.example");
}

#[test]
fn override_host_parses_its_address() {
    let host = OverrideHost("10.0.0.1:443".into());
    assert_eq!(host.address(), Some("10.0.0.1:443".parse().unwrap()));
    assert_eq!(OverrideHost("nope".into()).address(), None);
}
