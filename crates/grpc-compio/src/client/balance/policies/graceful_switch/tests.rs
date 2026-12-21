use std::time::Instant;

use super::super::testing::{S, config, endpoints, failure};
use super::*;

struct Run {
    lb: GracefulSwitch,
    now: Instant,
    last: Option<PickerUpdate>,
    connects: Vec<EndpointId>,
}

impl Run {
    fn new() -> Self {
        Run {
            lb: GracefulSwitch::new(BuildContext::detached(1)),
            now: Instant::now(),
            last: None,
            connects: Vec::new(),
        }
    }

    fn take(&mut self, mut out: Output) {
        self.connects.append(&mut out.connect);
        if out.state.is_some() {
            self.last = out.state;
        }
    }

    fn update(&mut self, json: &str, ids: impl IntoIterator<Item = EndpointId>) {
        let mut out = Output::default();
        let update = Update::new(Ok(endpoints(ids)), config(json));
        let _ = self.lb.update(update, self.now, &mut out);
        self.take(out);
    }

    fn set(&mut self, id: EndpointId, state: SubchannelState) {
        let mut out = Output::default();
        self.lb.endpoint_state(id, &state, self.now, &mut out);
        self.take(out);
    }

    fn state(&self) -> S {
        S::from(&self.last.as_ref().unwrap().state)
    }
}

const PF: &str = r#"[{"pick_first": {}}]"#;
const RR: &str = r#"[{"round_robin": {}}]"#;
const RH: &str = r#"[{"ring_hash_experimental": {}}]"#;

#[test]
fn keeps_the_old_policy_until_the_new_one_connects() {
    let mut r = Run::new();
    r.update(PF, [1, 2]);
    r.set(1, SubchannelState::Ready);
    assert_eq!(r.state(), S::Ready);
    r.connects.clear();
    r.update(RR, [1, 2]);
    // round_robin learns endpoint 1 is ready, so it is ready at once and
    // takes over.
    assert_eq!(r.lb.current_name(), Some("round_robin"));
    assert_eq!(r.lb.pending_name(), None);
    assert_eq!(r.state(), S::Ready);
    // It connects every endpoint, before it learns 1 is ready.
    assert_eq!(r.connects, [1, 2]);
}

#[test]
fn a_connecting_new_policy_waits_while_the_old_one_is_ready() {
    let mut r = Run::new();
    r.update(RR, [1]);
    r.set(1, SubchannelState::Ready);
    // pick_first on a new endpoint: connecting.
    r.update(PF, [2]);
    assert_eq!(r.lb.current_name(), Some("round_robin"));
    assert_eq!(r.lb.pending_name(), Some("pick_first"));
    r.set(2, SubchannelState::Connecting);
    assert_eq!(r.lb.pending_name(), Some("pick_first"));
    // The new one fails: it takes over (it is no longer connecting).
    r.set(2, failure("down"));
    assert_eq!(r.lb.current_name(), Some("pick_first"));
    assert_eq!(r.state(), S::Failure("down".into()));
}

#[test]
fn switches_when_the_old_policy_stops_being_ready() {
    let mut r = Run::new();
    r.update(RR, [1]);
    r.set(1, SubchannelState::Ready);
    r.update(PF, [2]);
    r.set(2, SubchannelState::Connecting);
    assert_eq!(r.lb.pending_name(), Some("pick_first"));
    r.set(1, failure("old down"));
    assert_eq!(r.lb.current_name(), Some("pick_first"));
    assert_eq!(r.state(), S::Connecting);
}

#[test]
fn going_back_cancels_the_switch_and_idle_new_policy_takes_over() {
    let mut r = Run::new();
    r.update(RR, [1]);
    r.set(1, SubchannelState::Ready);
    r.update(PF, [2]);
    assert_eq!(r.lb.pending_name(), Some("pick_first"));
    r.update(RR, [1]);
    assert_eq!(r.lb.pending_name(), None);
    assert_eq!(r.lb.current_name(), Some("round_robin"));
    // ring_hash starts idle: not connecting, so it takes over.
    r.update(RH, [2]);
    assert_eq!(r.lb.current_name(), Some("ring_hash_experimental"));
    assert_eq!(r.state(), S::Idle);
}
