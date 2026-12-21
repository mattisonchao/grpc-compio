use super::*;

#[test]
fn jitter_stays_within_a_fifth() {
    rt::test(|| async {
        for _ in 0..100 {
            let d = jittered(Duration::from_secs(10));
            assert!(
                d >= Duration::from_secs(8) && d <= Duration::from_secs(12),
                "{d:?}"
            );
        }
    });
}

#[test]
fn the_inbox_wakes_the_policy() {
    let inbox = Inbox::new(PolicyWaker::detached());
    assert!(!inbox.pending());
    inbox.push(3, Event::Fallback);
    assert!(inbox.pending());
    assert_eq!(inbox.take(), [(3, Event::Fallback)]);
    assert!(!inbox.pending());
}
