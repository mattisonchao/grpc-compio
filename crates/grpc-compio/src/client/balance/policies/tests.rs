use std::rc::Rc;

use super::*;

#[test]
fn tracker_counts_outstanding_and_outcomes() {
    let a = Rc::new(CallCounter::default());
    let b = Rc::new(CallCounter::default());
    let mut t1 = CallTracker::default();
    t1.track(a.clone());
    t1.track(b.clone());
    let mut t2 = CallTracker::default();
    t2.track(a.clone());
    assert_eq!(a.outstanding(), 2);
    assert_eq!(b.outstanding(), 1);
    t1.finish(true);
    assert_eq!(a.outstanding(), 1);
    assert_eq!(b.outstanding(), 0);
    t2.finish(false);
    assert_eq!(a.take_results(), (1, 1));
    assert_eq!(a.take_results(), (0, 0));
    assert_eq!(b.take_results(), (1, 0));
}

#[test]
fn dropped_tracker_closes_the_call_without_an_outcome() {
    let a = Rc::new(CallCounter::default());
    let mut t = CallTracker::default();
    t.track(a.clone());
    drop(t);
    assert_eq!(a.outstanding(), 0);
    assert_eq!(a.take_results(), (0, 0));
}

#[test]
fn rng_is_deterministic_and_in_range() {
    let mut a = Rng::new(7);
    let mut b = Rng::new(7);
    for _ in 0..1000 {
        let x = a.below(10);
        assert_eq!(x, b.below(10));
        assert!(x < 10);
        let u = a.unit();
        b.unit();
        assert!((0.0..1.0).contains(&u));
    }
    assert_eq!(Rng::new(1).below(0), 0);
    let p = PickRng::new(7);
    let mut r = Rng::new(7);
    assert_eq!(p.next_u64(), r.next_u64());
}
