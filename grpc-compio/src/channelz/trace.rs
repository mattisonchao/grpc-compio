//! Channel traces: the recent interesting events of a channel, subchannel
//! or server, kept by its core.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::time::{Instant, SystemTime};

use super::EntityRef;
use super::counters::Clock;
use crate::rt;

/// How many events a trace keeps; older ones are dropped, but still
/// counted.
pub const TRACE_EVENTS: usize = 32;

/// How much a trace event matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Severity {
    /// Something normal happened.
    Info,
    /// Something went wrong, but it may recover.
    Warning,
    /// Something failed.
    Error,
}

/// The entity a trace event is about, when it is a child.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceChild {
    /// A channel under this one.
    Channel(EntityRef),
    /// A subchannel of this channel.
    Subchannel(EntityRef),
}

/// One trace event, as a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TraceEvent {
    /// What happened.
    pub description: String,
    /// How much it matters.
    pub severity: Severity,
    /// When.
    pub at: SystemTime,
    /// The child it is about, if any.
    pub child: Option<TraceChild>,
}

/// A trace, as a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ChannelTrace {
    /// Events logged since the entity was created, including the ones
    /// dropped since.
    pub events_logged: u64,
    /// When the entity was created.
    pub created: SystemTime,
    /// The most recent events (at most [`TRACE_EVENTS`]), oldest first.
    pub events: Vec<TraceEvent>,
}

struct Event {
    description: String,
    severity: Severity,
    at: Instant,
    child: Option<TraceChild>,
}

/// The trace of one entity, written only by its core.
pub(crate) struct Trace {
    created: Instant,
    logged: Cell<u64>,
    events: RefCell<VecDeque<Event>>,
}

impl Trace {
    pub(crate) fn new() -> Self {
        Trace {
            created: rt::now(),
            logged: Cell::new(0),
            events: RefCell::new(VecDeque::new()),
        }
    }

    pub(crate) fn add(&self, severity: Severity, description: String, child: Option<TraceChild>) {
        self.logged.set(self.logged.get() + 1);
        let mut events = self.events.borrow_mut();
        if events.len() == TRACE_EVENTS {
            events.pop_front();
        }
        events.push_back(Event {
            description,
            severity,
            at: rt::now(),
            child,
        });
    }

    pub(crate) fn snapshot(&self, clock: &Clock) -> ChannelTrace {
        let wall = |at| clock.wall(Some(at)).unwrap_or(SystemTime::UNIX_EPOCH);
        ChannelTrace {
            events_logged: self.logged.get(),
            created: wall(self.created),
            events: self
                .events
                .borrow()
                .iter()
                .map(|event| TraceEvent {
                    description: event.description.clone(),
                    severity: event.severity,
                    at: wall(event.at),
                    child: event.child.clone(),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_latest_events_and_counts_all() {
        rt::test(|| async {
            let trace = Trace::new();
            for i in 0..TRACE_EVENTS + 3 {
                trace.add(Severity::Info, format!("event {i}"), None);
            }
            let child = TraceChild::Subchannel(EntityRef {
                id: 7,
                name: "sub".into(),
            });
            trace.add(Severity::Error, "failed".into(), Some(child.clone()));
            let snapshot = trace.snapshot(&Clock::now());
            assert_eq!(snapshot.events_logged, TRACE_EVENTS as u64 + 4);
            assert_eq!(snapshot.events.len(), TRACE_EVENTS);
            assert_eq!(snapshot.events[0].description, "event 4");
            let last = snapshot.events.last().unwrap();
            assert_eq!(last.severity, Severity::Error);
            assert_eq!(last.child, Some(child));
            assert!(snapshot.created <= last.at);
        });
    }
}
