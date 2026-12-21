use super::*;
use crate::client::balance::policies::testing::{endpoint, failure};

#[test]
fn failure_sticks_until_ready() {
    let mut e = Endpoints::default();
    assert_eq!(
        e.set(vec![endpoint(1), endpoint(2), endpoint(1)]),
        vec![1, 2]
    );
    assert_eq!(e.len(), 2);
    let c = e.report(1, &failure("down")).unwrap();
    assert!(c.failed);
    let c = e.report(1, &SubchannelState::Idle).unwrap();
    assert!(c.backoff_over);
    e.report(1, &SubchannelState::Connecting).unwrap();
    assert!(e.get(1).unwrap().state().is_failure());
    let c = e.report(1, &SubchannelState::Ready).unwrap();
    assert!(!c.was_ready);
    assert!(e.get(1).unwrap().is_ready());
    assert!(e.report(9, &SubchannelState::Ready).is_none());
}

#[test]
fn set_keeps_state_of_endpoints_that_stay() {
    let mut e = Endpoints::default();
    e.set(vec![endpoint(1), endpoint(2)]);
    e.report(2, &SubchannelState::Ready);
    assert_eq!(e.set(vec![endpoint(3), endpoint(2)]), vec![3]);
    assert!(e.get(2).unwrap().is_ready());
    assert_eq!(e.position(2), Some(1));
    assert!(e.get(1).is_none());
}

#[test]
fn aggregate_follows_round_robin_rules() {
    let mut e = Endpoints::default();
    assert!(e.aggregate().is_failure());
    e.set(vec![endpoint(1), endpoint(2), endpoint(3)]);
    assert!(matches!(e.aggregate(), SubchannelState::Idle));
    e.report(1, &failure("x"));
    assert!(matches!(e.aggregate(), SubchannelState::Idle));
    e.report(2, &SubchannelState::Connecting);
    assert!(matches!(e.aggregate(), SubchannelState::Connecting));
    e.report(3, &SubchannelState::Ready);
    assert!(e.aggregate().is_ready());
    e.report(2, &failure("y"));
    e.report(3, &failure("z"));
    match e.aggregate() {
        SubchannelState::TransientFailure(s) => assert_eq!(s.message(), "z"),
        other => panic!("{other:?}"),
    }
}
