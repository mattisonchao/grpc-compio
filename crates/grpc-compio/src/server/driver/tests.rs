use super::*;

#[test]
fn temporary_accept_errors() {
    for kind in [
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::NotConnected,
        io::ErrorKind::Interrupted,
    ] {
        assert!(is_temporary(&kind.into()), "{kind:?}");
    }
    assert!(!is_temporary(&io::ErrorKind::PermissionDenied.into()));
    // Not the accept's errors: an accepted connection that can't be set up
    // (macOS's EINVAL for one reset in the backlog) is dropped before the
    // slot sees anything (`rt`'s `accept_set_up`).
    assert!(!is_temporary(&io::ErrorKind::InvalidInput.into()));
    #[cfg(unix)]
    assert!(is_temporary(&io::Error::from_raw_os_error(libc::EMFILE)));
}
