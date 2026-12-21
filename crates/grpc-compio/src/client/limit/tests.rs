use super::*;
use std::task::Waker;

fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn places_go_to_waiting_calls_in_order() {
    let limit = Rc::new(Concurrency::new(1));
    let Poll::Ready(first) = poll(&mut Acquire::new(&limit)) else {
        panic!("the first call waits");
    };
    let mut second = Acquire::new(&limit);
    let mut third = Acquire::new(&limit);
    assert!(poll(&mut second).is_pending());
    assert!(poll(&mut third).is_pending());
    assert!(poll(&mut second).is_pending());

    drop(first);
    assert!(poll(&mut third).is_pending(), "the second came first");
    let Poll::Ready(second_permit) = poll(&mut second) else {
        panic!("the second call has the place");
    };
    drop(second_permit);
    let Poll::Ready(third_permit) = poll(&mut third) else {
        panic!("the third call has the place");
    };
    drop(third_permit);
    assert_eq!(limit.running.get(), 0);
}

#[test]
fn a_call_that_stops_waiting_leaves_or_passes_on() {
    let limit = Rc::new(Concurrency::new(0));
    assert_eq!(limit.max, 1);
    let Poll::Ready(first) = poll(&mut Acquire::new(&limit)) else {
        panic!("the first call waits");
    };
    let mut gone = Acquire::new(&limit);
    assert!(poll(&mut gone).is_pending());
    drop(gone);
    assert!(limit.queue.borrow().is_empty());

    // Granted but dropped before it took the place: the next call has it.
    let mut granted = Acquire::new(&limit);
    let mut next = Acquire::new(&limit);
    assert!(poll(&mut granted).is_pending());
    assert!(poll(&mut next).is_pending());
    drop(first);
    drop(granted);
    assert!(poll(&mut next).is_ready());
}

#[test]
fn the_permit_hook_gives_the_place_back_at_the_end() {
    let limit = Rc::new(Concurrency::new(1));
    limit.running.set(1);
    let hook = PermitHook(Cell::new(Some(Permit(limit.clone()))));
    hook.on_end(&mut Status::ok(""));
    assert_eq!(limit.running.get(), 0);
    hook.on_end(&mut Status::ok(""));
    assert_eq!(limit.running.get(), 0);
}

#[test]
fn no_limits_means_no_waiting() {
    assert!(CallLimits::default().is_empty());
    assert!(CallLimits::new(None, None).is_empty());
    assert!(!CallLimits::new(Some(1), None).is_empty());
    assert!(!CallLimits::new(None, Some((1, Duration::from_secs(1)))).is_empty());
    assert_eq!(Rate::new(0, Duration::from_secs(1)).limit, 1);
}
