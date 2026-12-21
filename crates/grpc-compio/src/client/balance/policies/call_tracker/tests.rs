use super::*;

fn tracked(counter: &Rc<CallCounter>) -> CallTracker {
    let mut tracker = CallTracker::default();
    tracker.track(counter.clone());
    tracker
}

#[test]
fn finish_with_counts_how_far_calls_got() {
    let counter = Rc::new(CallCounter::default());
    tracked(&counter).finish_with(CallEnd::not_sent());
    tracked(&counter).finish_with(CallEnd::sent(true, true));
    tracked(&counter).finish_with(CallEnd::sent(false, false));
    tracked(&counter).finish_with(CallEnd::sent(false, true));
    tracked(&counter).finish(true);
    assert_eq!(counter.outstanding(), 0);
    assert_eq!(counter.take_results(), (2, 2));
    assert_eq!(counter.take_send_results(), (1, 2));
    assert_eq!(counter.take_send_results(), (0, 0));
}
