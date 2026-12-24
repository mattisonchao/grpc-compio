use super::*;

#[test]
fn errors_raised_here_are_told_from_the_clients() {
    // A reason with no frame behind it (a stream's error, as h2 gives it to
    // the server): raised here unless it is NO_ERROR.
    assert!(h2_raised_here(&h2::Error::from(h2::Reason::PROTOCOL_ERROR)));
    assert!(!h2_raised_here(&h2::Error::from(h2::Reason::NO_ERROR)));
}
