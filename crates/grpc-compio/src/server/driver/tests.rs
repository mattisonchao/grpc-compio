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
    #[cfg(unix)]
    assert!(is_temporary(&io::Error::from_raw_os_error(libc::EMFILE)));
}
