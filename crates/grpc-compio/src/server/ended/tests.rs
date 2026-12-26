use super::*;

#[test]
fn errors_raised_here_are_told_from_the_clients() {
    // A reason with no frame behind it (a stream's error, as h2 gives it to
    // the server): raised here unless it is NO_ERROR.
    assert!(h2_raised_here(&h2::Error::from(h2::Reason::PROTOCOL_ERROR)));
    assert!(!h2_raised_here(&h2::Error::from(h2::Reason::NO_ERROR)));
}

#[test]
fn a_slot_warns_once_per_window_and_counts_the_rest() {
    let mut limiter = Limiter::default();
    let start = crate::rt::now();
    // The first close warns, with nothing held back.
    assert_eq!(limiter.admit(start), Some(0));
    // The window's other closes are held back and counted.
    assert_eq!(limiter.admit(start + Duration::from_secs(1)), None);
    assert_eq!(limiter.admit(start + WARN_WINDOW / 2), None);
    let last = start + WARN_WINDOW - Duration::from_millis(1);
    assert_eq!(limiter.admit(last), None);
    // The first close after the window warns with that count, and starts
    // a new window.
    let next = start + WARN_WINDOW;
    assert_eq!(limiter.admit(next), Some(3));
    assert_eq!(limiter.admit(next + Duration::from_secs(1)), None);
    assert_eq!(limiter.admit(next + 2 * WARN_WINDOW), Some(1));
}

#[test]
fn a_second_close_in_the_window_is_logged_at_debug() {
    // A thread of its own, so a limiter of its own: the first close warns,
    // the second is held back.
    std::thread::spawn(|| {
        let error = h2::Error::from(h2::Reason::PROTOCOL_ERROR);
        h2(None, &error);
        h2(None, &error);
        LIMITER.with_borrow(|limiter| assert_eq!(limiter.suppressed, 1));
    })
    .join()
    .unwrap();
}
