use super::super::testing::{Harness, S, endpoints, failure, kind};
use super::*;

const RR: &str = r#"[{"round_robin": {}}]"#;

#[test]
fn connects_every_endpoint_and_rotates_over_ready_ones() {
    let mut h = Harness::new(RR);
    h.update(endpoints([1, 2, 3])).unwrap();
    assert_eq!(h.connects(), [1, 2, 3]);
    assert_eq!(h.state(), S::Connecting);
    h.set(1, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Connecting);
    assert_eq!(kind(&h.pick()), "queue");
    h.ready([1, 3]);
    assert_eq!(h.state(), S::Ready);
    let spread = h.spread(100);
    assert_eq!(spread.get(&1), Some(&50));
    assert_eq!(spread.get(&3), Some(&50));
    // In turn: the next two picks differ.
    assert_ne!(h.picked(), h.picked());
}

#[test]
fn reconnects_lost_and_backed_off_endpoints() {
    let mut h = Harness::new(RR);
    h.update(endpoints([1, 2])).unwrap();
    h.connects();
    h.ready([1, 2]);
    h.set(1, SubchannelState::Idle);
    assert_eq!(h.connects(), [1]);
    // A lost connection may mean the server went away.
    assert_eq!(h.resolutions(), 1);
    assert_eq!(h.spread(10).keys().copied().collect::<Vec<_>>(), [2]);
    h.set(2, failure("refused"));
    assert_eq!(h.resolutions(), 1);
    h.set(1, failure("refused"));
    assert_eq!(h.state(), S::Failure("refused".into()));
    // Sticky: reconnecting doesn't leave transient failure.
    h.set(2, SubchannelState::Idle);
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Failure("refused".into()));
    assert_eq!(kind(&h.pick()), "fail refused");
    h.ready([2]);
    assert_eq!(h.state(), S::Ready);
}

#[test]
fn no_endpoints_fails_and_asks_to_resolve_again() {
    let mut h = Harness::new(RR);
    assert!(h.update(vec![]).is_err());
    assert_eq!(h.state(), S::Failure(no_endpoints().message().into()));
    assert_eq!(h.resolutions(), 1);
}

#[test]
fn resolver_error_keeps_endpoints() {
    let mut h = Harness::new(RR);
    assert!(h.update_with(Err(Status::unavailable("dns down"))).is_err());
    assert_eq!(h.state(), S::Failure("dns down".into()));
    h.update(endpoints([1])).unwrap();
    h.ready([1]);
    h.update_with(Err(Status::unavailable("dns down"))).unwrap();
    assert_eq!(h.state(), S::Ready);
    assert_eq!(h.picked(), 1);
}

#[test]
fn update_keeps_ready_endpoints_and_drops_removed_ones() {
    let mut h = Harness::new(RR);
    h.update(endpoints([1, 2])).unwrap();
    h.ready([1, 2]);
    h.connects();
    h.update(endpoints([2, 3])).unwrap();
    assert_eq!(h.connects(), [3]);
    assert_eq!(h.spread(4).keys().copied().collect::<Vec<_>>(), [2]);
    // Reports for removed endpoints are ignored.
    h.set(1, failure("gone"));
    assert_eq!(h.resolutions(), 0);
}
