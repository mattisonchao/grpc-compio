use super::*;
use crate::Code;

#[test]
fn running_calls_past_the_limit_are_shed() {
    let load = Rc::new(SlotLoad::new(LoadShed::new().concurrency_limit(2)));
    let a = load.run().unwrap();
    let b = load.run().unwrap();
    let shed = load.run().unwrap_err();
    assert_eq!(shed.code(), Code::ResourceExhausted);
    assert!(shed.metadata().get(PUSHBACK).is_none());
    assert_eq!(load.counts(), (2, 0));
    drop(a);
    let c = load.run().unwrap();
    assert!(c.is_some());
    drop((b, c));
    assert_eq!(load.counts(), (0, 0));
}

#[test]
fn nothing_counts_without_limits() {
    let load = Rc::new(SlotLoad::new(LoadShed::new()));
    for _ in 0..10 {
        assert!(load.run().unwrap().is_none());
    }
    assert!(load.buffer().unwrap().is_none());
    let waiting: Vec<_> = (0..10).map(|_| load.wait().unwrap()).collect();
    assert_eq!(load.counts(), (0, 10));
    drop(waiting);
    assert_eq!(load.counts(), (0, 0));
}

#[test]
fn waiting_calls_past_the_limit_find_no_room() {
    let load = Rc::new(SlotLoad::new(LoadShed::new().queue_limit(1)));
    let a = load.wait().unwrap();
    assert!(load.wait().is_none());
    drop(a);
    assert!(load.wait().is_some());
}

#[test]
fn shed_calls_carry_the_pushback() {
    let load = SlotLoad::new(LoadShed::new().retry_pushback(Duration::from_millis(250)));
    let shed = load.shed("busy");
    assert_eq!(shed.code(), Code::ResourceExhausted);
    assert_eq!(shed.message(), "server overloaded: busy");
    assert_eq!(
        shed.metadata().get(PUSHBACK).unwrap().to_str().unwrap(),
        "250"
    );
}

#[test]
fn buffered_bytes_count_until_taken_or_dropped() {
    let load = Rc::new(SlotLoad::new(LoadShed::new().max_buffered_bytes(100)));
    let mut a = load.buffer().unwrap().unwrap();
    let mut b = load.buffer().unwrap().unwrap();
    a.set(30);
    b.set(50);
    assert_eq!(load.buffered(), 80);
    // The handler took part of what `a` held.
    a.set(10);
    assert_eq!(load.buffered(), 60);
    drop(b);
    assert_eq!(load.buffered(), 10);
    drop(a);
    assert_eq!(load.buffered(), 0);
}

#[test]
fn new_calls_are_shed_while_the_slot_holds_its_budget() {
    let shed = LoadShed::new()
        .max_buffered_bytes(100)
        .retry_pushback(Duration::from_millis(50));
    let load = Rc::new(SlotLoad::new(shed));
    let mut a = load.buffer().unwrap().unwrap();
    a.set(99);
    let mut b = load.buffer().unwrap().unwrap();
    b.set(1);
    let shed = load.buffer().unwrap_err();
    assert_eq!(shed.code(), Code::ResourceExhausted);
    assert!(
        shed.message().contains("memory budget"),
        "{}",
        shed.message()
    );
    assert_eq!(
        shed.metadata().get(PUSHBACK).unwrap().to_str().unwrap(),
        "50"
    );
    // The handler took `b`'s message: room again.
    b.set(0);
    assert!(load.buffer().unwrap().is_some());
    drop((a, b));
    assert_eq!(load.buffered(), 0);
}

#[test]
fn a_message_fits_only_while_its_missing_bytes_fit() {
    let load = Rc::new(SlotLoad::new(LoadShed::new().max_buffered_bytes(100)));
    let mut a = load.buffer().unwrap().unwrap();
    a.set(40);
    assert!(a.check(60).is_ok(), "up to the budget fits");
    let failed = a.check(61).unwrap_err();
    assert_eq!(failed.code(), Code::ResourceExhausted);
    // Past the budget, a message here whole is still handed over.
    let mut b = load.buffer().unwrap().unwrap();
    b.set(70);
    assert!(b.check(0).is_ok());
    assert!(b.check(1).is_err());
    drop(a);
    assert!(b.check(30).is_ok());
}

#[test]
fn a_zero_budget_sheds_every_call() {
    let load = Rc::new(SlotLoad::new(LoadShed::new().max_buffered_bytes(0)));
    assert!(load.buffer().is_err());
}
