use std::rc::Rc;

use super::{EndpointPicker, Output, PickArgs, PickResult, SubchannelState};
use crate::Status;

/// A picker that always answers the same, for states with nothing to pick.
pub(crate) enum FixedPicker {
    Queue,
    ExitIdle,
    Fail(Status),
}

impl EndpointPicker for FixedPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        match self {
            FixedPicker::Queue => PickResult::Queue,
            FixedPicker::ExitIdle => PickResult::ExitIdle,
            FixedPicker::Fail(status) => PickResult::Fail(status.clone()),
        }
    }
}

thread_local! {
    static EXIT_IDLE: Rc<dyn EndpointPicker> = Rc::new(FixedPicker::ExitIdle);
    static QUEUE: Rc<dyn EndpointPicker> = Rc::new(FixedPicker::Queue);
}

/// The picker for a state with no ready endpoint: idle exits idle,
/// connecting queues, failure fails. The idle and connecting ones are
/// shared, so a driver can tell an unchanged state by the picker.
pub fn fixed_picker(state: &SubchannelState) -> Rc<dyn EndpointPicker> {
    match state {
        SubchannelState::Idle => EXIT_IDLE.with(Rc::clone),
        SubchannelState::Connecting | SubchannelState::Ready => QUEUE.with(Rc::clone),
        SubchannelState::TransientFailure(status) => Rc::new(FixedPicker::Fail(status.clone())),
    }
}

/// Publishes `state` with a [`fixed_picker`].
pub(crate) fn publish_fixed(state: SubchannelState, out: &mut Output) {
    let picker = fixed_picker(&state);
    out.publish(state, picker);
}

/// The status of picks when there are no endpoints.
pub(crate) fn no_endpoints() -> Status {
    Status::unavailable("name resolver returned no addresses")
}
