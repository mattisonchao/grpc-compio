use std::task::Waker;

use super::*;

fn full() -> Post<usize> {
    let post = Post::new("api-0".to_owned());
    for n in 0..CAPACITY {
        post.try_send(n).unwrap();
    }
    post
}

/// One poll of a send.
fn send(post: &Post<usize>, ticket: &mut Ticket<'_, usize>, n: usize) -> Poll<Result<(), Refused>> {
    let mut cx = Context::from_waker(Waker::noop());
    post.poll_send(ticket, &mut Some(n), None, &mut cx)
}

fn receive(post: &Post<usize>) -> Option<usize> {
    match post.poll_receive(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(message) => message,
        Poll::Pending => panic!("nothing to receive"),
    }
}

#[test]
fn nobody_passes_those_waiting() {
    let post = full();
    let (mut a, mut b) = (Ticket::new(&post), Ticket::new(&post));
    assert!(send(&post, &mut a, 5000).is_pending());
    assert!(send(&post, &mut b, 5001).is_pending());
    assert_eq!(receive(&post), Some(0));
    // The room is a's.
    assert_eq!(post.try_send(9).unwrap_err(), (9, Refused::Full));
    assert!(send(&post, &mut b, 5001).is_pending());
    assert_eq!(send(&post, &mut a, 5000), Poll::Ready(Ok(())));
    assert_eq!(receive(&post), Some(1));
    assert_eq!(send(&post, &mut b, 5001), Poll::Ready(Ok(())));
    let rest: Vec<usize> = (0..CAPACITY).filter_map(|_| receive(&post)).collect();
    assert_eq!(rest[CAPACITY - 2..], [5000, 5001]);
}

#[test]
fn a_dropped_sender_passes_its_room_on() {
    let post = full();
    let mut a = Ticket::new(&post);
    let mut b = Ticket::new(&post);
    assert!(send(&post, &mut a, 5000).is_pending());
    assert!(send(&post, &mut b, 5001).is_pending());
    receive(&post);
    drop(a);
    assert_eq!(send(&post, &mut b, 5001), Poll::Ready(Ok(())));
    assert!(post.waiting().is_none());
}

#[test]
fn closed_it_keeps_what_it_has_unless_told_to_discard() {
    for discard in [false, true] {
        let post = full();
        let mut a = Ticket::new(&post);
        assert!(send(&post, &mut a, 5000).is_pending());
        post.close(discard);
        assert_eq!(send(&post, &mut a, 5000), Poll::Ready(Err(Refused::Closed)));
        assert_eq!(post.try_send(1).unwrap_err(), (1, Refused::Closed));
        assert_eq!(receive(&post), (!discard).then_some(0));
    }
}

/// Who waits is named, with how many wait.
#[test]
fn it_says_who_waits_first() {
    let post = full();
    assert_eq!(post.waiting(), None, "full, but nobody waits");
    let mut cx = Context::from_waker(Waker::noop());
    let (mut first, mut second) = (Ticket::new(&post), Ticket::new(&post));
    let send = |ticket: &mut _, from, cx: &mut _| post.poll_send(ticket, &mut Some(0), from, cx);
    assert!(send(&mut first, Some("api-1"), &mut cx).is_pending());
    assert!(send(&mut second, None, &mut cx).is_pending());
    assert_eq!(post.waiting(), Some((2, "api-1".to_owned())));
    drop(first);
    assert_eq!(post.waiting(), Some((1, "outside the slots".to_owned())));
}
