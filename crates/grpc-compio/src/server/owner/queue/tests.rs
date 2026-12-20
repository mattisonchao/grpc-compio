use std::time::{Duration, Instant};

use super::*;

fn queue(running: usize, queued: usize) -> CallQueue<u32> {
    CallQueue::new(ConcurrencyLimit { running, queued })
}

/// Offers `call` and, when it may start, starts it.
fn arrive(q: &mut CallQueue<u32>, call: u32, deadline: Option<Instant>) -> Offer<u32> {
    let offer = q.offer(call, deadline, true);
    if let Offer::Start(_) = offer {
        q.opened();
    }
    offer
}

#[test]
fn calls_past_the_limit_wait_their_turn_in_order() {
    let mut q = queue(2, 3);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    assert_eq!(arrive(&mut q, 2, None), Offer::Start(2));
    assert_eq!(arrive(&mut q, 3, None), Offer::Queued);
    assert_eq!(arrive(&mut q, 4, None), Offer::Queued);
    assert_eq!(q.len(), 2);
    // No room until a call ends.
    assert_eq!(q.next(), None);
    q.ended();
    assert_eq!(q.next(), Some(3));
    q.opened();
    assert_eq!(q.next(), None);
    q.ended();
    q.ended();
    assert_eq!(q.next(), Some(4));
    q.opened();
    assert_eq!(q.next(), None);
    assert_eq!(q.running(), 1);
}

#[test]
fn a_full_queue_turns_calls_away() {
    let mut q = queue(1, 1);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    assert_eq!(arrive(&mut q, 2, None), Offer::Queued);
    assert_eq!(arrive(&mut q, 3, None), Offer::Full(3));
    // A queue of zero sheds at once at the limit (tonic's load_shed).
    let mut q = queue(1, 0);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    assert_eq!(arrive(&mut q, 2, None), Offer::Full(2));
}

#[test]
fn no_room_outside_turns_calls_away_too() {
    let mut q = queue(1, 4);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    assert_eq!(q.offer(2, None, false), Offer::Full(2));
    // Room outside matters only to calls that would wait.
    q.ended();
    assert_eq!(q.offer(3, None, false), Offer::Start(3));
}

#[test]
fn a_new_call_never_jumps_the_queue() {
    let mut q = queue(1, 4);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    assert_eq!(arrive(&mut q, 2, None), Offer::Queued);
    q.ended();
    // The driver has not taken call 2 yet: call 3 queues behind it.
    assert_eq!(arrive(&mut q, 3, None), Offer::Queued);
    assert_eq!(q.next(), Some(2));
}

#[test]
fn a_taken_call_that_never_runs_leaves_room_for_the_next() {
    let mut q = queue(1, 4);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    arrive(&mut q, 2, None);
    arrive(&mut q, 3, None);
    q.ended();
    // Call 2 was refused before its handler: it never opened.
    assert_eq!(q.next(), Some(2));
    assert_eq!(q.next(), Some(3));
    q.opened();
    assert_eq!(q.next(), None);
}

#[test]
fn waiting_calls_expire_at_their_deadlines() {
    let t0 = Instant::now();
    let at = |ms| t0 + Duration::from_millis(ms);
    let mut q = queue(1, 8);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    arrive(&mut q, 2, Some(at(30)));
    arrive(&mut q, 3, None);
    arrive(&mut q, 4, Some(at(10)));
    arrive(&mut q, 5, Some(at(20)));
    assert_eq!(q.poll_timeout(), Some(at(10)));

    let mut out = Vec::new();
    q.expire(at(9), &mut out);
    assert!(out.is_empty());
    q.expire(at(20), &mut out);
    assert_eq!(out, [4, 5]);
    assert_eq!(q.poll_timeout(), Some(at(30)));
    assert_eq!(q.len(), 2);

    // Taking the call with the earliest deadline moves the timer on.
    q.ended();
    assert_eq!(q.next(), Some(2));
    assert_eq!(q.poll_timeout(), None);
    q.opened();
    out.clear();
    q.expire(at(1000), &mut out);
    assert!(out.is_empty(), "call 3 has no deadline");
    assert_eq!(q.len(), 1);
}

#[test]
fn calls_given_up_on_leave_the_queue_in_order() {
    let t0 = Instant::now();
    let at = |ms| t0 + Duration::from_millis(ms);
    let mut q = queue(1, 3);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    arrive(&mut q, 2, Some(at(10)));
    arrive(&mut q, 3, None);
    arrive(&mut q, 4, Some(at(20)));
    assert_eq!(arrive(&mut q, 5, None), Offer::Full(5));

    let mut out = Vec::new();
    q.remove_where(|call| *call == 2, &mut out);
    assert_eq!(out, [2]);
    assert_eq!(q.len(), 2);
    // Call 2's deadline went with it.
    assert_eq!(q.poll_timeout(), Some(at(20)));
    // Its place is free at once.
    assert_eq!(arrive(&mut q, 6, None), Offer::Queued);
    assert_eq!(q.running(), 1, "a call that leaves the queue never ran");

    // The rest start in the order they came.
    q.ended();
    assert_eq!(q.next(), Some(3));
    q.opened();
    q.ended();
    assert_eq!(q.next(), Some(4));
    assert_eq!(q.poll_timeout(), None);
    q.opened();
    q.ended();
    assert_eq!(q.next(), Some(6));
}

#[test]
fn removing_nothing_keeps_the_queue_as_it_was() {
    let t0 = Instant::now();
    let mut q = queue(1, 4);
    assert_eq!(arrive(&mut q, 1, None), Offer::Start(1));
    arrive(&mut q, 2, Some(t0));
    arrive(&mut q, 3, None);
    let mut seen = Vec::new();
    let mut out = Vec::new();
    q.remove_where(
        |call| {
            seen.push(*call);
            false
        },
        &mut out,
    );
    assert_eq!(seen, [2, 3], "each waiting call is asked once, in order");
    assert!(out.is_empty());
    assert_eq!(q.len(), 2);
    assert_eq!(q.poll_timeout(), Some(t0));

    // Every call can go, and the queue is empty after.
    q.remove_where(|_| true, &mut out);
    assert_eq!(out, [2, 3]);
    assert_eq!(q.len(), 0);
    assert_eq!(q.poll_timeout(), None);
    q.ended();
    assert_eq!(q.next(), None);
}
