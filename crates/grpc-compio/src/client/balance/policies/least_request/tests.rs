use super::super::testing::{Harness, S, config, config_errors, endpoints, failure};
use super::*;

const LR: &str = r#"[{"least_request_experimental": {}}]"#;

fn choice_count(json: &str) -> u32 {
    config(json)
        .as_any()
        .downcast_ref::<Config>()
        .unwrap()
        .choice_count
}

#[test]
fn config_defaults_caps_and_rejects() {
    assert_eq!(choice_count(LR), 2);
    assert_eq!(
        choice_count(r#"[{"least_request_experimental": {"choiceCount": 5}}]"#),
        5
    );
    assert_eq!(
        choice_count(r#"[{"least_request_experimental": {"choiceCount": 25}}]"#),
        10
    );
    assert_eq!(
        config_errors(r#"[{"least_request_experimental": {"choiceCount": 1}}]"#),
        [(
            "loadBalancingConfig[0].least_request_experimental.choiceCount".to_owned(),
            "must be at least 2".to_owned()
        )]
    );
}

#[test]
fn picks_the_endpoint_with_fewest_calls_in_flight() {
    // With as many choices as endpoints, nearly every pick sees all.
    let mut h = Harness::new(r#"[{"least_request_experimental": {"choiceCount": 10}}]"#);
    h.update(endpoints([1, 2, 3])).unwrap();
    h.ready([1, 2, 3]);
    let mut open = Vec::new();
    for _ in 0..30 {
        match h.pick() {
            PickResult::Ready(p) => open.push(p),
            other => panic!("{other:?}"),
        }
    }
    let mut per = [0; 4];
    for p in &open {
        per[p.endpoint as usize] += 1;
    }
    assert!(per[1..].iter().all(|&n| (9..=11).contains(&n)), "{per:?}");
    // End every call of endpoint 2: the next picks go there.
    open.retain(|p| p.endpoint != 2);
    let mut next = Vec::new();
    for _ in 0..5 {
        match h.pick() {
            PickResult::Ready(p) => next.push(p),
            other => panic!("{other:?}"),
        }
    }
    assert!(next.iter().all(|p| p.endpoint == 2));
}

#[test]
fn finished_calls_free_their_endpoint() {
    let mut h = Harness::new(r#"[{"least_request_experimental": {"choiceCount": 10}}]"#);
    h.update(endpoints([1, 2])).unwrap();
    h.ready([1, 2]);
    let first = match h.pick() {
        PickResult::Ready(p) => p,
        other => panic!("{other:?}"),
    };
    let held = first.endpoint;
    // Picks go to the other endpoint while the first call is open.
    for _ in 0..5 {
        let PickResult::Ready(p) = h.pick() else {
            panic!()
        };
        assert_ne!(p.endpoint, held);
        p.tracker.finish(true);
    }
    first.tracker.finish(true);
    // Loads carry over to a new picker.
    h.set(1, SubchannelState::Ready);
    let PickResult::Ready(a) = h.pick() else {
        panic!()
    };
    let PickResult::Ready(b) = h.pick() else {
        panic!()
    };
    assert_ne!(a.endpoint, b.endpoint);
}

#[test]
fn two_choices_balance_load() {
    let mut h = Harness::new(LR);
    h.update(endpoints(1..=4)).unwrap();
    h.ready(1..=4);
    let mut open = Vec::new();
    for _ in 0..400 {
        let PickResult::Ready(p) = h.pick() else {
            panic!()
        };
        open.push(p);
    }
    let mut per = [0; 5];
    for p in &open {
        per[p.endpoint as usize] += 1;
    }
    // Power of two choices keeps every endpoint near 100.
    assert!(per[1..].iter().all(|&n| (90..=110).contains(&n)), "{per:?}");
}

#[test]
fn states_follow_round_robin() {
    let mut h = Harness::new(LR);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1, 2]);
    h.set(1, failure("x"));
    h.set(2, failure("y"));
    assert_eq!(h.state(), S::Failure("y".into()));
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
}
