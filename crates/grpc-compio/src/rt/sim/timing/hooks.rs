//! What grpc-compio's client and server tell the recordings.

use std::rc::{Rc, Weak};
use std::time::Instant;

use http::HeaderMap;

use super::record::{Arrival, Attempt, AttemptKind, Ping, PingKind, Recording, Recordings, Side};
use crate::Status;

/// The recordings of one call's attempts: those alive when the call
/// started.
#[derive(Clone)]
pub(crate) struct CallTiming(Rc<CallRecord>);

struct CallRecord {
    call: u64,
    method: String,
    deadline: Option<Instant>,
    recordings: Vec<Weak<Recording>>,
}

/// A call to `path` with `deadline` started its first attempt; `None` when
/// nothing records.
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) fn call(path: &str, deadline: Option<Instant>) -> Option<CallTiming> {
    let recordings = Recordings::current()?;
    let live = recordings.live();
    if live.is_empty() {
        return None;
    }
    let timing = CallTiming(Rc::new(CallRecord {
        call: recordings.next_call(),
        method: path.to_owned(),
        deadline,
        recordings: live.iter().map(Rc::downgrade).collect(),
    }));
    timing.attempt(0, 0, AttemptKind::First);
    Some(timing)
}

#[cfg_attr(not(feature = "client"), allow(dead_code))]
impl CallTiming {
    fn each(&self, mut f: impl FnMut(&Recording)) {
        for recording in self.0.recordings.iter().filter_map(Weak::upgrade) {
            f(&recording);
        }
    }

    /// Attempt `number` started, sending `previous` as
    /// `grpc-previous-rpc-attempts`.
    pub(crate) fn attempt(&self, number: u32, previous: u32, kind: AttemptKind) {
        let attempt = Attempt {
            call: self.0.call,
            method: self.0.method.clone(),
            number,
            kind,
            previous,
            at: crate::rt::now(),
            ended: None,
            deadline: self.0.deadline,
            machine: compio_sim::machine::current(),
            status: None,
        };
        self.each(|recording| recording.attempts.borrow_mut().push(attempt.clone()));
    }

    /// Attempt `number` ended with `status`.
    pub(crate) fn ended(&self, number: u32, status: &Status) {
        self.end(|attempt| attempt.number == number, status);
    }

    /// The call ended with `status`: so did its attempts still going.
    pub(crate) fn call_ended(&self, status: &Status) {
        self.end(|_| true, status);
    }

    fn end(&self, which: impl Fn(&Attempt) -> bool, status: &Status) {
        let now = crate::rt::now();
        let call = self.0.call;
        self.each(|recording| {
            let mut attempts = recording.attempts.borrow_mut();
            let open = attempts
                .iter_mut()
                .filter(|a| a.call == call && a.ended.is_none() && which(a));
            for attempt in open {
                attempt.ended = Some(now);
                attempt.status = Some(status.clone());
            }
        });
    }
}

/// A call to `path` arrived at a server at `arrived`, with `deadline` and
/// `headers`.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) fn arrival(
    path: &str,
    arrived: Option<Instant>,
    deadline: Option<Instant>,
    headers: &HeaderMap,
) {
    let Some(recordings) = Recordings::current() else {
        return;
    };
    let at = arrived.unwrap_or_else(crate::rt::now);
    let arrival = Arrival {
        method: path.to_owned(),
        at,
        machine: compio_sim::machine::current(),
        timeout: deadline.map(|deadline| deadline.saturating_duration_since(at)),
        previous: headers
            .get("grpc-previous-rpc-attempts")
            .and_then(|v| v.to_str().ok()?.parse().ok())
            .unwrap_or(0),
    };
    recordings.each(|recording| recording.arrivals.borrow_mut().push(arrival.clone()));
}

/// A keep-alive PING event on `side`.
pub(crate) fn ping(side: Side, kind: PingKind) {
    let Some(recordings) = Recordings::current() else {
        return;
    };
    let ping = Ping {
        at: crate::rt::now(),
        machine: compio_sim::machine::current(),
        side,
        kind,
    };
    recordings.each(|recording| recording.pings.borrow_mut().push(ping.clone()));
}
