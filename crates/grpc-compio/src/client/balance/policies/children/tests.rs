use std::collections::BTreeSet;

use super::super::testing::{S, config, endpoint, endpoint_at};
use super::super::{PickArgs, PickResult};
use super::*;
use crate::metadata::MetadataMap;

fn rr() -> Rc<dyn LbConfig> {
    config(r#"[{"round_robin": {}}]"#)
}

fn manager() -> ChildManager {
    ChildManager::new(BuildContext::detached(7))
}

fn name(s: &str) -> Rc<str> {
    Rc::from(s)
}

fn state(m: &ChildManager, child: &str) -> S {
    S::from(&m.state(child).expect("a child").state)
}

/// The endpoints child `child`'s picker spreads `n` picks over.
fn picked(m: &ChildManager, child: &str, n: usize) -> BTreeSet<EndpointId> {
    let md = MetadataMap::new();
    let ext = http::Extensions::new();
    let picker = &m.state(child).expect("a child").picker;
    (0..n)
        .map(|_| match picker.pick(&PickArgs::new("/s/M", &md, &ext)) {
            PickResult::Ready(p) => p.endpoint,
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn children_get_the_endpoints_under_their_name() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = manager();
    m.set_endpoints(Ok(vec![
        endpoint_at(1, &["a"]),
        endpoint_at(2, &["a", "deeper"]),
        endpoint_at(3, &["b"]),
        // No path: no child gets it.
        endpoint(4),
    ]));
    assert!(m.update(&name("a"), rr(), false, now, &mut out));
    assert!(m.update(&name("b"), rr(), false, now, &mut out));
    assert_eq!(
        m.names().map(|n| &**n).collect::<Vec<_>>(),
        ["a", "b"],
        "children are kept by name, in order"
    );
    for id in [1, 2] {
        assert_eq!(
            m.endpoint_state(id, &SubchannelState::Ready, now, &mut out),
            [name("a")]
        );
    }
    assert_eq!(state(&m, "a"), S::Ready);
    assert_eq!(state(&m, "b"), S::Connecting);
    assert_eq!(picked(&m, "a", 8), BTreeSet::from([1, 2]));
    // An endpoint no child has changes nothing.
    assert!(
        m.endpoint_state(4, &SubchannelState::Ready, now, &mut out)
            .is_empty()
    );
    assert_eq!(
        m.endpoint_state(3, &SubchannelState::Ready, now, &mut out),
        [name("b")]
    );
    assert_eq!(picked(&m, "b", 4), BTreeSet::from([3]));
}

/// One endpoint (one subchannel) under two children, as two xDS clusters
/// with one backend address: both hear its state, each once, even when
/// it is under one of them twice (#135).
#[test]
fn an_endpoint_under_two_children_reaches_both() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = manager();
    m.set_endpoints(Ok(vec![
        endpoint_at(1, &["a"]),
        endpoint_at(1, &["b", "x"]),
        endpoint_at(1, &["b", "y"]),
    ]));
    m.update(&name("a"), rr(), false, now, &mut out);
    m.update(&name("b"), rr(), false, now, &mut out);
    assert_eq!(
        m.endpoint_state(1, &SubchannelState::Ready, now, &mut out),
        [name("a"), name("b")]
    );
    assert_eq!(state(&m, "a"), S::Ready);
    assert_eq!(state(&m, "b"), S::Ready);
    assert_eq!(picked(&m, "a", 2), BTreeSet::from([1]));
    assert_eq!(picked(&m, "b", 2), BTreeSet::from([1]));
}

#[test]
fn a_child_made_later_hears_its_endpoints_states() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = manager();
    m.set_endpoints(Ok(vec![endpoint_at(1, &["a"]), endpoint_at(2, &["b"])]));
    m.update(&name("a"), rr(), false, now, &mut out);
    // Endpoint 2 is ready before child b exists.
    assert!(
        m.endpoint_state(2, &SubchannelState::Ready, now, &mut out)
            .is_empty()
    );
    m.update(&name("b"), rr(), false, now, &mut out);
    assert_eq!(state(&m, "b"), S::Ready);
    assert_eq!(picked(&m, "b", 2), BTreeSet::from([2]));
}

#[test]
fn a_deactivated_child_is_kept_for_the_retention_time() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = manager();
    m.set_endpoints(Ok(vec![endpoint_at(1, &["a"]), endpoint_at(2, &["b"])]));
    m.update(&name("a"), rr(), false, now, &mut out);
    m.update(&name("b"), rr(), false, now, &mut out);
    m.endpoint_state(2, &SubchannelState::Ready, now, &mut out);

    m.deactivate("b", now);
    assert!(!m.is_active("b") && m.is_active("a"));
    assert_eq!(m.poll_timeout(), Some(now + CHILD_RETENTION));
    // Deactivating again doesn't push its removal back.
    m.deactivate("b", now + Duration::from_secs(60));
    assert_eq!(m.poll_timeout(), Some(now + CHILD_RETENTION));

    // Kept, still connected, until the retention time.
    m.timer(now + CHILD_RETENTION - Duration::from_secs(1), &mut out);
    assert_eq!(state(&m, "b"), S::Ready);

    // Used again in time: it stays, with nothing to remove.
    m.reactivate("b");
    assert!(m.is_active("b"));
    assert_eq!(m.poll_timeout(), None);
    m.timer(now + CHILD_RETENTION * 2, &mut out);
    assert_eq!(state(&m, "b"), S::Ready);
}

#[test]
fn stale_children_are_dropped() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = manager();
    m.set_endpoints(Ok(vec![endpoint_at(1, &["a"]), endpoint_at(2, &["b"])]));
    m.update(&name("a"), rr(), false, now, &mut out);
    m.update(&name("b"), rr(), false, now, &mut out);

    // Out of use for the retention time: removed.
    m.deactivate("b", now);
    m.timer(now + CHILD_RETENTION, &mut out);
    assert!(m.state("b").is_none());
    assert_eq!(m.names().map(|n| &**n).collect::<Vec<_>>(), ["a"]);
    // Its endpoint changes nothing now, and it comes back fresh.
    assert!(
        m.endpoint_state(2, &SubchannelState::Ready, now, &mut out)
            .is_empty()
    );
    assert!(m.update(&name("b"), rr(), false, now, &mut out));
    assert!(m.is_active("b"));

    // remove drops a child at once.
    m.remove("a");
    assert!(m.state("a").is_none());
    assert_eq!(m.names().map(|n| &**n).collect::<Vec<_>>(), ["b"]);
}
