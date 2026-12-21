use std::time::Duration;

use super::super::testing::{Harness, S, config_errors, endpoint, endpoints, failure, kind};
use super::*;

const PF: &str = r#"[{"pick_first": {}}]"#;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Endpoint `n` at `address`.
fn at(n: EndpointId, address: &str) -> EndpointState {
    EndpointState {
        addresses: Rc::from(vec![address.parse().unwrap()]),
        ..endpoint(n)
    }
}

#[test]
fn tries_endpoints_in_order() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2, 3])).unwrap();
    assert_eq!(h.connects(), [1]);
    assert_eq!(h.state(), S::Connecting);
    h.set(1, SubchannelState::Connecting);
    h.set(1, failure("one down"));
    assert_eq!(h.connects(), [2]);
    assert_eq!(h.state(), S::Connecting);
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.state(), S::Ready);
    assert_eq!(h.picked(), 2);
}

#[test]
fn the_next_endpoint_starts_after_the_connection_attempt_delay() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2, 3])).unwrap();
    assert_eq!(h.connects(), [1]);
    h.set(1, SubchannelState::Connecting);
    h.advance(ms(249));
    assert!(h.connects().is_empty());
    h.advance(ms(1));
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Connecting);
    h.advance(ms(250));
    assert_eq!(h.connects(), [3]);
    // The last endpoint waits for the attempts to end.
    assert_eq!(h.lb.poll_timeout(), None);
    assert_eq!(h.state(), S::Connecting);
    // The earlier attempts kept running: the first ready one wins.
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
}

#[test]
fn the_first_to_connect_stops_the_other_attempts() {
    // gRFC A61, as gRPC C++: once one endpoint connects, the attempts still
    // in flight stop; endpoints not being dialed are left alone.
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2, 3, 4])).unwrap();
    assert_eq!(h.connects(), [1]);
    h.set(1, SubchannelState::Connecting);
    h.advance(ms(250));
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Connecting);
    h.advance(ms(250));
    assert_eq!(h.connects(), [3]);
    h.set(3, SubchannelState::Connecting);
    assert!(h.cancels().is_empty());
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
    assert_eq!(h.cancels(), [1, 3], "4 was never dialed");
    // They go back to idle; the selection holds.
    h.set(1, SubchannelState::Idle);
    h.set(3, SubchannelState::Idle);
    assert_eq!(h.picked(), 2);
    assert!(h.connects().is_empty() && h.cancels().is_empty());
}

#[test]
fn the_attempt_delay_comes_from_the_context() {
    let ctx = BuildContext::detached(1).with_attempt_delay(ms(1000));
    let mut h = Harness::with_context(PF, &ctx);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1]);
    h.set(1, SubchannelState::Connecting);
    h.advance(ms(999));
    assert!(h.connects().is_empty());
    h.advance(ms(1));
    assert_eq!(h.connects(), [2]);
}

#[test]
fn the_pass_ends_once_every_endpoint_failed() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    h.connects();
    h.advance(ms(250));
    assert_eq!(h.connects(), [2]);
    h.set(2, failure("b"));
    // Endpoint 1 is still connecting.
    assert_eq!(h.state(), S::Connecting);
    assert_eq!(h.resolutions(), 0);
    h.set(1, failure("a"));
    assert_eq!(h.state(), S::Failure("b".into()));
    assert_eq!(h.resolutions(), 1);
}

#[test]
fn a_new_pass_skips_endpoints_in_backoff_and_waits_on_connecting_ones() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2, 3])).unwrap();
    h.set(1, failure("a"));
    h.set(2, failure("b"));
    h.set(3, failure("c"));
    assert_eq!(h.state(), S::Failure("c".into()));
    h.connects();
    h.set(2, SubchannelState::Idle);
    h.set(2, SubchannelState::Connecting);
    h.set(3, SubchannelState::Idle);
    h.connects();
    // A new list: 1 is in backoff, so 2 (connecting) is the attempt.
    h.update(endpoints([1, 2, 3])).unwrap();
    assert!(h.connects().is_empty());
    // Sticky failure: still failing during the new pass.
    assert_eq!(h.state(), S::Failure("c".into()));
    h.advance(ms(250));
    assert_eq!(h.connects(), [3]);
    h.set(3, SubchannelState::Ready);
    assert_eq!(h.picked(), 3);
}

#[test]
fn address_families_interleave_across_endpoints() {
    let mut h = Harness::new(PF);
    h.update(vec![
        at(1, "[::1]:443"),
        at(2, "[::2]:443"),
        at(3, "10.0.0.3:443"),
        at(4, "10.0.0.4:443"),
    ])
    .unwrap();
    let mut order = h.connects();
    for _ in 0..3 {
        h.advance(ms(250));
        order.extend(h.connects());
    }
    assert_eq!(order, [1, 3, 2, 4]);
}

#[test]
fn all_failing_retries_each_after_backoff() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    h.connects();
    h.set(1, failure("a"));
    h.set(2, failure("b"));
    assert_eq!(h.state(), S::Failure("b".into()));
    assert_eq!(h.resolutions(), 1);
    assert_eq!(kind(&h.pick()), "fail b");
    h.connects();
    h.set(1, SubchannelState::Idle);
    assert_eq!(h.connects(), [1]);
    h.set(1, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Failure("b".into()));
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.picked(), 1);
}

#[test]
fn while_failing_each_round_of_failures_asks_to_resolve() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    h.set(1, failure("a"));
    h.set(2, failure("b"));
    assert_eq!(h.resolutions(), 1);
    h.set(1, SubchannelState::Idle);
    h.set(1, failure("a2"));
    assert_eq!(h.state(), S::Failure("a2".into()));
    assert_eq!(h.resolutions(), 0);
    h.set(1, SubchannelState::Idle);
    h.set(1, failure("a3"));
    assert_eq!(h.resolutions(), 1);
}

#[test]
fn failure_sticks_through_a_new_list_until_ready() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1])).unwrap();
    h.set(1, failure("a"));
    h.connects();
    h.update(endpoints([2])).unwrap();
    assert_eq!(h.connects(), [2]);
    assert_eq!(h.state(), S::Failure("a".into()));
    h.set(2, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Failure("a".into()));
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.state(), S::Ready);
}

#[test]
fn lost_connection_goes_idle_until_a_call() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    h.connects();
    h.set(1, SubchannelState::Ready);
    h.set(1, SubchannelState::Idle);
    assert_eq!(h.state(), S::Idle);
    assert_eq!(kind(&h.pick()), "exit idle");
    assert_eq!(h.resolutions(), 1);
    h.exit_idle();
    assert_eq!(h.connects(), [1]);
    assert_eq!(h.state(), S::Connecting);
}

#[test]
fn update_keeps_a_selected_endpoint_that_stays() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    h.connects();
    h.set(1, SubchannelState::Ready);
    h.update(endpoints([3, 1])).unwrap();
    assert!(h.connects().is_empty());
    assert_eq!(h.picked(), 1);
    h.update(endpoints([3])).unwrap();
    assert_eq!(h.connects(), [3]);
    assert_eq!(h.state(), S::Connecting);
}

#[test]
fn records_attempts_and_disconnections() {
    use std::sync::Arc;

    use crate::metrics::{MetricsScope, TestRecorder};

    let recorder = Arc::new(TestRecorder::default());
    let ctx = BuildContext::detached(1)
        .with_metrics(MetricsScope::new(recorder.clone(), "dns:///svc:443"));
    let mut h = Harness::with_context(PF, &ctx);
    let [succeeded, failed, lost] = [
        "grpc.lb.pick_first.connection_attempts_succeeded",
        "grpc.lb.pick_first.connection_attempts_failed",
        "grpc.lb.pick_first.disconnections",
    ];
    h.update(endpoints([1, 2, 3])).unwrap();
    h.set(1, SubchannelState::Connecting);
    h.set(1, failure("one down"));
    assert_eq!(recorder.sum(failed), 1.0);
    // Happy Eyeballs: 2 and 3 race; only the first to connect counts.
    h.set(2, SubchannelState::Connecting);
    h.advance(ms(250));
    h.set(3, SubchannelState::Connecting);
    h.set(3, SubchannelState::Ready);
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 3);
    assert_eq!(recorder.sum(succeeded), 1.0);
    assert_eq!(recorder.sum(lost), 0.0);
    // An endpoint failing while another is selected isn't an attempt.
    h.set(1, SubchannelState::Idle);
    h.set(1, failure("again"));
    assert_eq!(recorder.sum(failed), 1.0);
    h.set(3, SubchannelState::Idle);
    assert_eq!(recorder.sum(lost), 1.0);
    // The next call reconnects: endpoint 2 is ready already, selected
    // without a new attempt.
    h.exit_idle();
    assert_eq!(recorder.sum(succeeded), 1.0);
    let records = recorder.take();
    assert!(records.iter().all(|r| r.labels == ["dns:///svc:443"]));
    assert!(records.iter().all(|r| r.optional_labels.is_empty()));
}

#[test]
fn shuffles_when_asked() {
    let mut firsts = std::collections::BTreeSet::new();
    for seed in 0..20 {
        let config =
            super::super::testing::config(r#"[{"pick_first": {"shuffleAddressList": true}}]"#);
        let mut lb = config.build(&BuildContext::detached(seed));
        let mut out = Output::default();
        lb.update(
            Update::new(Ok(endpoints(1..=5)), config),
            Instant::now(),
            &mut out,
        )
        .unwrap();
        firsts.insert(out.connect[0]);
    }
    assert!(firsts.len() > 1);
    assert_eq!(
        config_errors(r#"[{"pick_first": {"shuffleAddressList": 1}}]"#)[0].0,
        "loadBalancingConfig[0].pick_first.shuffleAddressList"
    );
}

fn weighted(weights: &[u32]) -> Vec<EndpointState> {
    weights
        .iter()
        .enumerate()
        .map(|(i, w)| EndpointState {
            weight: *w,
            ..endpoint(i as EndpointId + 1)
        })
        .collect()
}

/// How often each endpoint comes first over many shuffles.
fn firsts(weights: &[u32], is_weighted: bool) -> Vec<u32> {
    let mut counts = vec![0; weights.len()];
    let mut rng = Rng::new(7);
    for _ in 0..8000 {
        let mut list = weighted(weights);
        shuffle(&mut list, &mut rng, is_weighted);
        assert_eq!(list.len(), weights.len());
        counts[list[0].id as usize - 1] += 1;
    }
    counts
}

// gRFC A113: endpoint i comes first with probability weight_i / total.
#[test]
fn weighted_shuffling_follows_the_weights() {
    let c = firsts(&[1, 3], true);
    assert!((5600..6400).contains(&c[1]), "{c:?}");
    // A weight of 0 counts as 1.
    let c = firsts(&[0, 1], true);
    assert!((3600..4400).contains(&c[0]), "{c:?}");
    // Unweighted, the weights don't matter.
    let c = firsts(&[1, 3], false);
    assert!((3600..4400).contains(&c[1]), "{c:?}");
    // Every endpoint stays, once.
    let mut list = weighted(&[5, 1, 2, 9]);
    shuffle(&mut list, &mut Rng::new(1), true);
    let mut ids: Vec<_> = list.iter().map(|e| e.id).collect();
    ids.sort();
    assert_eq!(ids, [1, 2, 3, 4]);
}

#[test]
fn the_weighted_shuffling_variable_is_read_as_cpp_reads_it() {
    use std::ffi::OsStr;
    let on = |v: &str| env_flag_on(Some(OsStr::new(v)));
    assert!(on("true") && on("TRUE") && on("Yes") && on("1"));
    assert!(!on("false") && !on("no") && !on("0") && !on("on") && !on(""));
    assert!(!env_flag_on(None));
    // Unset in tests.
    assert!(!weighted_shuffling_enabled());
}
