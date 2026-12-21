use std::collections::BTreeMap;

use super::super::testing::{Harness, config, config_errors, endpoints};
use super::*;

const RS: &str = r#"[{"random_subsetting_experimental": {"subsetSize": 3,
    "childPolicy": [{"round_robin": {}}]}}]"#;

#[test]
fn config_requires_size_and_child() {
    let c = config(RS);
    let c = c.as_any().downcast_ref::<Config>().unwrap();
    assert_eq!(c.subset_size, 3);
    assert_eq!(c.child.name(), "round_robin");
    let e = config_errors(r#"[{"random_subsetting_experimental": {"subsetSize": 0}}]"#);
    assert_eq!(e.len(), 2);
    assert_eq!(
        e[1].0,
        "loadBalancingConfig[0].random_subsetting_experimental.subsetSize"
    );
}

#[test]
fn the_child_gets_only_the_subset() {
    let mut h = Harness::new(RS);
    h.update(endpoints(1..=10)).unwrap();
    let connected = h.connects();
    assert_eq!(connected.len(), 3);
    // Others' states don't reach the child.
    let outside = (1..=10).find(|id| !connected.contains(id)).unwrap();
    h.set(outside, SubchannelState::Ready);
    h.ready(connected.iter().copied());
    assert_eq!(h.spread(30).len(), 3);
    // Fewer endpoints than the size: all of them.
    h.update(endpoints([1, 2])).unwrap();
    h.ready([1, 2]);
    assert_eq!(h.spread(10).len(), 2);
}

#[test]
fn subsets_are_stable_and_spread_across_clients() {
    let all = endpoints(1..=20);
    let base: Vec<EndpointId> = subset(all.clone(), 5, 7).iter().map(|e| e.id).collect();
    // Removing an endpoint outside the subset changes nothing.
    let outside = (1..=20).find(|id| !base.contains(id)).unwrap();
    let fewer: Vec<EndpointState> = all.iter().filter(|e| e.id != outside).cloned().collect();
    let again: Vec<EndpointId> = subset(fewer, 5, 7).iter().map(|e| e.id).collect();
    assert_eq!(base, again);
    // Over many clients every endpoint is used about as often.
    let mut uses: BTreeMap<EndpointId, usize> = BTreeMap::new();
    for seed in 0..2000 {
        for e in subset(all.clone(), 5, seed) {
            *uses.entry(e.id).or_default() += 1;
        }
    }
    assert_eq!(uses.len(), 20);
    // 2000 * 5 / 20 = 500 each.
    assert!(uses.values().all(|&n| (400..600).contains(&n)), "{uses:?}");
}
