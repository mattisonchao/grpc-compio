use std::collections::BTreeMap;

use super::super::testing::{
    Harness, S, config, config_errors, endpoint, endpoints, failure, kind,
};
use super::*;
use crate::metadata::MetadataMap;

const RH: &str = r#"[{"ring_hash_experimental": {}}]"#;

fn sizes(json: &str) -> (u64, u64) {
    let c = config(json);
    let c = c.as_any().downcast_ref::<Config>().unwrap();
    (c.min_ring_size, c.max_ring_size)
}

#[test]
fn config_defaults_bounds_and_cap() {
    assert_eq!(sizes(RH), (1024, RING_SIZE_CAP));
    assert_eq!(
        sizes(r#"[{"ring_hash_experimental": {"minRingSize": 10, "maxRingSize": 100}}]"#),
        (10, 100)
    );
    assert_eq!(
        sizes(r#"[{"ring_hash_experimental": {"minRingSize": 8000, "maxRingSize": 9000}}]"#),
        (RING_SIZE_CAP, RING_SIZE_CAP)
    );
    let e = config_errors(r#"[{"ring_hash_experimental": {"minRingSize": 0}}]"#);
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].ring_hash_experimental.minRingSize"
    );
    let e = config_errors(r#"[{"ring_hash_experimental": {"maxRingSize": 8388609}}]"#);
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].ring_hash_experimental.maxRingSize"
    );
    let e =
        config_errors(r#"[{"ring_hash_experimental": {"minRingSize": 20, "maxRingSize": 10}}]"#);
    assert_eq!(e[0].1, "must not be greater than maxRingSize");
    let e = config_errors(r#"[{"ring_hash_experimental": {"requestHashHeader": "x-key-bin"}}]"#);
    assert_eq!(e[0].1, "must not be a binary header");
    let e = config_errors(r#"[{"ring_hash_experimental": {"requestHashHeader": "bad header"}}]"#);
    assert_eq!(e[0].1, "is not a valid header name");
}

fn per_endpoint(ring: &[Entry]) -> BTreeMap<usize, usize> {
    let mut m = BTreeMap::new();
    for &(_, i) in ring {
        *m.entry(i).or_default() += 1;
    }
    m
}

#[test]
fn ring_size_follows_min_and_max() {
    let eps = [("a:1", 1), ("b:1", 1), ("c:1", 1)];
    // The lightest share (1/3) times 1024, rounded up, scaled back.
    let ring = build_ring(&eps, 1024, 4096);
    assert_eq!(ring.len(), 1026);
    assert!(ring.windows(2).all(|w| w[0].0 <= w[1].0));
    let counts = per_endpoint(&ring);
    assert_eq!(
        counts.values().copied().collect::<Vec<_>>(),
        [342, 342, 342]
    );
    // Capped by the max.
    assert_eq!(build_ring(&eps, 1024, 100).len(), 100);
    // Entries are the hashes of "<key>_<n>".
    assert!(ring.iter().any(|&(h, i)| i == 0 && h == xxh64(b"a:1_0", 0)));
    assert!(
        ring.iter()
            .any(|&(h, i)| i == 2 && h == xxh64(b"c:1_341", 0))
    );
}

#[test]
fn ring_entries_follow_weights() {
    let ring = build_ring(&[("a:1", 1), ("b:1", 3)], 100, 4096);
    // A quarter of a ring of 100 (the min) and three quarters.
    let counts = per_endpoint(&ring);
    assert_eq!((counts[&0], counts[&1]), (25, 75));
    // The lightest gets at least its share of the min, rounded up: 2 of
    // 1024 / 1001, so the ring has 2002 entries.
    let ring = build_ring(&[("a:1", 1), ("b:1", 1000)], 1024, 4096);
    assert_eq!(ring.len(), 2002);
    assert_eq!(per_endpoint(&ring)[&0], 2);
    // Unless that passes the max.
    let ring = build_ring(&[("a:1", 1), ("b:1", 1000)], 4096, 1000);
    assert_eq!(ring.len(), 1000);
    assert_eq!(per_endpoint(&ring)[&0], 1);
}

fn hash_landing_on(h: &Harness, target: EndpointId) -> u64 {
    let md = MetadataMap::new();
    (0..u64::MAX)
            .map(|k| k.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .find(|&hash| matches!(h.pick_with(Some(hash), &md), PickResult::Ready(p) if p.endpoint == target))
            .unwrap()
}

fn pick_hash(h: &Harness, hash: u64) -> String {
    kind(&h.pick_with(Some(hash), &MetadataMap::new()))
}

#[test]
fn same_hash_same_endpoint() {
    let mut h = Harness::new(RH);
    h.update(endpoints(1..=4)).unwrap();
    assert!(h.connects().is_empty(), "connects lazily");
    assert_eq!(h.state(), S::Idle);
    h.ready(1..=4);
    let mut seen = BTreeMap::new();
    for k in 0..2000u64 {
        let hash = k.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let a = pick_hash(&h, hash);
        assert_eq!(a, pick_hash(&h, hash));
        *seen.entry(a).or_insert(0) += 1;
    }
    // Spread roughly evenly.
    assert_eq!(seen.len(), 4);
    assert!(seen.values().all(|&n| (350..650).contains(&n)), "{seen:?}");
}

#[test]
fn removing_an_endpoint_moves_few_other_calls() {
    let mut h = Harness::new(RH);
    h.update(endpoints(1..=4)).unwrap();
    h.ready(1..=4);
    let hashes: Vec<u64> = (0..500u64)
        .map(|k| k.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        .collect();
    let before: Vec<String> = hashes.iter().map(|&x| pick_hash(&h, x)).collect();
    h.update(endpoints(1..=3)).unwrap();
    // The ring is rebuilt with more entries per endpoint, so a few calls
    // of the others move too, but most stay.
    let kept: Vec<(&String, String)> = hashes
        .iter()
        .zip(&before)
        .filter(|(_, b)| *b != "ready 4")
        .map(|(&x, b)| (b, pick_hash(&h, x)))
        .collect();
    let stayed = kept.iter().filter(|(b, a)| *b == a).count();
    assert!(
        stayed * 100 >= kept.len() * 75,
        "{stayed} of {}",
        kept.len()
    );
}

#[test]
fn idle_endpoint_is_connected_by_the_pick() {
    let mut h = Harness::new(RH);
    h.update(endpoints([1, 2])).unwrap();
    h.ready([2]);
    let hash = hash_landing_on(&h, 2);
    // Find a hash landing on endpoint 1 by making 1 ready on a copy.
    let mut other = Harness::new(RH);
    other.update(endpoints([1, 2])).unwrap();
    other.ready([1]);
    let to_one = hash_landing_on(&other, 1);
    assert_eq!(pick_hash(&h, to_one), "connect 1");
    assert_eq!(pick_hash(&h, hash), "ready 2");
    h.set(1, SubchannelState::Connecting);
    assert_eq!(pick_hash(&h, to_one), "queue");
    h.set(1, SubchannelState::Ready);
    assert_eq!(pick_hash(&h, to_one), "ready 1");
}

#[test]
fn failed_first_endpoint_falls_over_to_the_next() {
    let mut h = Harness::new(RH);
    h.update(endpoints([1, 2, 3])).unwrap();
    h.ready([1]);
    let to_one = hash_landing_on(&h, 1);
    h.set(1, failure("one down"));
    assert_eq!(h.resolutions(), 1);
    // The pick moves on to the next endpoint on the ring, which is idle.
    // (The policy itself is connecting one of them already.)
    let r = pick_hash(&h, to_one);
    assert!(
        ["connect 2", "connect 3", "queue"].contains(&r.as_str()),
        "{r}"
    );
    // When the next is failing too, any ready endpoint further on.
    h.ready([2, 3]);
    let r = pick_hash(&h, to_one);
    assert!(r == "ready 2" || r == "ready 3", "{r}");
    h.set(2, failure("two down"));
    h.set(3, failure("three down"));
    assert_eq!(pick_hash(&h, to_one), "fail one down");
    assert!(matches!(h.state(), S::Failure(_)));
}

#[test]
fn aggregate_state_follows_a42() {
    let mut h = Harness::new(RH);
    h.update(endpoints([1, 2, 3])).unwrap();
    assert_eq!(h.state(), S::Idle);
    // One failure of several reads as connecting, and the policy starts
    // another attempt itself.
    h.set(1, failure("x"));
    assert_eq!(h.state(), S::Connecting);
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Connecting);
    h.set(2, failure("y"));
    assert_eq!(h.state(), S::Failure("x".into()));
    assert_eq!(h.connects(), [3]);
    h.set(3, SubchannelState::Ready);
    assert_eq!(h.state(), S::Ready);
    // A single endpoint that fails is a failure.
    let mut one = Harness::new(RH);
    one.update(endpoints([1])).unwrap();
    one.set(1, failure("z"));
    assert_eq!(one.state(), S::Failure("z".into()));
}

#[test]
fn failed_endpoint_reconnects_after_backoff() {
    let mut h = Harness::new(RH);
    h.update(endpoints([1, 2])).unwrap();
    h.set(1, failure("x"));
    h.connects();
    h.set(1, SubchannelState::Idle);
    assert_eq!(h.connects(), [1]);
    // Still failing until ready.
    h.set(1, SubchannelState::Connecting);
    h.set(2, failure("y"));
    assert!(matches!(h.state(), S::Failure(_)));
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.state(), S::Ready);
}

#[test]
fn exit_idle_connects_one_endpoint() {
    let mut h = Harness::new(RH);
    h.update(endpoints([1, 2])).unwrap();
    h.exit_idle();
    assert_eq!(h.connects(), [1]);
    h.set(1, SubchannelState::Connecting);
    h.exit_idle();
    assert!(h.connects().is_empty());
}

#[test]
fn header_hash_and_random_hash() {
    let mut h = Harness::new(r#"[{"ring_hash_experimental": {"requestHashHeader": "X-Key"}}]"#);
    h.update(endpoints(1..=3)).unwrap();
    h.ready(1..=3);
    let mut md = MetadataMap::new();
    md.insert("x-key", "user-7".parse().unwrap());
    let first = kind(&h.pick_with(None, &md));
    for _ in 0..20 {
        assert_eq!(kind(&h.pick_with(None, &md)), first);
    }
    // The pick's own hash is not used when a header is configured.
    assert_eq!(kind(&h.pick_with(Some(1), &md)), first);
    // Without the header, picks spread at random over ready endpoints.
    let empty = MetadataMap::new();
    let spread: std::collections::BTreeSet<String> =
        (0..50).map(|_| kind(&h.pick_with(None, &empty))).collect();
    assert_eq!(spread.len(), 3);
}

#[test]
fn random_hash_prefers_ready_and_connects_at_most_one() {
    let mut h = Harness::new(RH);
    h.update(endpoints(1..=3)).unwrap();
    let empty = MetadataMap::new();
    assert!(kind(&h.pick_with(None, &empty)).starts_with("connect "));
    h.set(2, SubchannelState::Connecting);
    assert_eq!(kind(&h.pick_with(None, &empty)), "queue");
    h.set(3, SubchannelState::Ready);
    for _ in 0..20 {
        assert_eq!(kind(&h.pick_with(None, &empty)), "ready 3");
    }
}

#[test]
fn no_endpoints_fails() {
    let mut h = Harness::new(RH);
    assert!(h.update(vec![]).is_err());
    assert!(matches!(h.state(), S::Failure(_)));
    assert_eq!(h.resolutions(), 1);
    h.update(vec![endpoint(1)]).unwrap();
    assert_eq!(h.state(), S::Idle);
}
