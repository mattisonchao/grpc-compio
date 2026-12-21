use super::alpn_with;

#[test]
fn ours_first_then_the_configs_others() {
    let theirs = vec![b"http/1.1".to_vec(), b"h2".to_vec(), b"x".to_vec()];
    assert_eq!(
        alpn_with(b"h2", &theirs),
        [b"h2".to_vec(), b"http/1.1".to_vec(), b"x".to_vec()]
    );
    // For QUIC: h3 first, and h2 (which QUIC can't carry) dropped.
    assert_eq!(
        alpn_with(b"h3", &[b"h2".to_vec(), b"h3".to_vec()]),
        [b"h3".to_vec()]
    );
    assert_eq!(alpn_with(b"h2", &[]), [b"h2".to_vec()]);
}
