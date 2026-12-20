//! Channel traces: the recent interesting events of a channel, subchannel
//! or server, kept by its core.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::time::{Instant, SystemTime};

use super::EntityRef;
use super::counters::Clock;
use crate::rt;

/// How much memory, in bytes, each node's trace may use by default, as gRPC
/// C++'s `GRPC_ARG_MAX_CHANNEL_TRACE_EVENT_MEMORY_PER_NODE`; see
/// [`Channelz::max_trace_event_memory_per_node`](super::Channelz::max_trace_event_memory_per_node).
pub const DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE: usize = 4096;

/// How many events a trace kept before 0.9.
#[deprecated(
    since = "0.9.0",
    note = "traces are capped by memory: see `DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE`"
)]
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
    /// The most recent events, as many as the trace's memory holds, oldest
    /// first.
    pub events: Vec<TraceEvent>,
}

struct Event {
    description: String,
    severity: Severity,
    at: Instant,
    child: Option<TraceChild>,
}

impl Event {
    /// The memory the event uses: itself and the text it holds, as gRPC
    /// C++ counts it.
    fn memory(&self) -> usize {
        let child = match &self.child {
            Some(TraceChild::Channel(child) | TraceChild::Subchannel(child)) => child.name.len(),
            None => 0,
        };
        std::mem::size_of::<Event>() + self.description.len() + child
    }
}

/// The trace of one entity, written only by its core.
pub(crate) struct Trace {
    created: Instant,
    logged: Cell<u64>,
    events: RefCell<VecDeque<Event>>,
    /// The memory the events use, as [`Event::memory`] counts it.
    memory: Cell<usize>,
    /// The most memory the events may use; 0 turns the trace off.
    max_memory: usize,
}

impl Trace {
    /// A trace whose events use at most `max_memory` bytes.
    pub(crate) fn new(max_memory: usize) -> Self {
        Trace {
            created: rt::now(),
            logged: Cell::new(0),
            events: RefCell::new(VecDeque::new()),
            memory: Cell::new(0),
            max_memory,
        }
    }

    pub(crate) fn add(&self, severity: Severity, description: String, child: Option<TraceChild>) {
        // With no memory, as in gRPC C++, the trace is off: nothing is kept
        // or counted.
        if self.max_memory == 0 {
            return;
        }
        self.logged.set(self.logged.get() + 1);
        let event = Event {
            description,
            severity,
            at: rt::now(),
            child,
        };
        let mut memory = self.memory.get() + event.memory();
        let mut events = self.events.borrow_mut();
        events.push_back(event);
        // The oldest go first; an event too big for the whole trace leaves
        // it empty.
        while memory > self.max_memory
            && let Some(oldest) = events.pop_front()
        {
            memory -= oldest.memory();
        }
        self.memory.set(memory);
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

    fn event_size(description: &str) -> usize {
        std::mem::size_of::<Event>() + description.len()
    }

    #[test]
    fn keeps_the_latest_events_that_fit_and_counts_all() {
        rt::test(|| async {
            // Room for four events of nine-byte descriptions.
            let trace = Trace::new(4 * event_size("event 10;"));
            for i in 10..20 {
                trace.add(Severity::Info, format!("event {i};"), None);
            }
            let snapshot = trace.snapshot(&Clock::now());
            assert_eq!(snapshot.events_logged, 10);
            let kept: Vec<_> = snapshot
                .events
                .iter()
                .map(|e| e.description.as_str())
                .collect();
            assert_eq!(kept, ["event 16;", "event 17;", "event 18;", "event 19;"]);
            // A child's name counts too: it takes the room of the oldest two.
            let child = TraceChild::Subchannel(EntityRef {
                id: 7,
                name: "x".repeat(event_size("")),
            });
            trace.add(Severity::Error, "failed;".into(), Some(child.clone()));
            let snapshot = trace.snapshot(&Clock::now());
            assert_eq!(snapshot.events_logged, 11);
            assert_eq!(snapshot.events.len(), 3);
            assert_eq!(snapshot.events[0].description, "event 18;");
            let last = snapshot.events.last().unwrap();
            assert_eq!(last.severity, Severity::Error);
            assert_eq!(last.child, Some(child));
            assert!(snapshot.created <= last.at);
        });
    }

    #[test]
    fn an_event_bigger_than_the_trace_leaves_it_empty() {
        rt::test(|| async {
            let trace = Trace::new(event_size("small") + 10);
            trace.add(Severity::Info, "small".into(), None);
            assert_eq!(trace.snapshot(&Clock::now()).events.len(), 1);
            trace.add(Severity::Info, "much too big for it".into(), None);
            let snapshot = trace.snapshot(&Clock::now());
            assert_eq!(snapshot.events_logged, 2);
            assert!(snapshot.events.is_empty());
            // The memory went back to nothing: a small one fits again.
            trace.add(Severity::Info, "small".into(), None);
            assert_eq!(trace.snapshot(&Clock::now()).events.len(), 1);
        });
    }

    #[test]
    fn no_memory_turns_the_trace_off() {
        rt::test(|| async {
            let trace = Trace::new(0);
            trace.add(Severity::Info, "created".into(), None);
            let snapshot = trace.snapshot(&Clock::now());
            assert_eq!(snapshot.events_logged, 0);
            assert!(snapshot.events.is_empty());
        });
    }

    #[test]
    fn the_default_keeps_about_as_many_as_before() {
        let room = DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE / event_size("Subchannel created");
        assert!((20..=48).contains(&room), "{room}");
    }
}
