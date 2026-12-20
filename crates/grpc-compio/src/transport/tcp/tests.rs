use super::*;

#[test]
fn user_timeout_follows_the_keepalive_until_set() {
    let mut options = TcpOptions::default();
    assert_eq!(options.user_timeout(), None);
    options.set_keepalive_user_timeout(Some(Duration::from_secs(20)));
    assert_eq!(options.user_timeout(), Some(Duration::from_secs(20)));
    options.set_user_timeout(Some(Duration::from_secs(3)));
    assert_eq!(options.user_timeout(), Some(Duration::from_secs(3)));
    options.set_keepalive_user_timeout(Some(Duration::from_secs(9)));
    assert_eq!(options.user_timeout(), Some(Duration::from_secs(3)));
    // Set to None: unset, even with keep-alive on.
    options.set_user_timeout(None);
    assert_eq!(options.user_timeout(), None);
}
