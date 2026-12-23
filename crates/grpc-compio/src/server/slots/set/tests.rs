use std::io;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use super::*;

fn set(count: usize) -> Set {
    let names = (0..count).map(|slot| format!("api-{slot}")).collect();
    Set::new(names, 1, &Boxes::default())
}

#[test]
fn slots_are_listed_by_name() {
    let set = set(3);
    assert_eq!(set.list(&[1]), "slot api-1");
    assert_eq!(set.list(&[0, 2]), "slots api-0, api-2");
}

/// Any slot may be asked to warn: it says nothing that can fail, whichever
/// slots are late, or none.
#[test]
fn warning_works_in_every_phase() {
    let set = set(2);
    for slot in 0..2 {
        set.warn(slot, WARN_EVERY);
    }
    set.change(|state| state.phases[0] = Phase::Made(Vec::new()));
    set.warn(0, WARN_EVERY);
    set.change(|state| state.phases[1] = Phase::Registered);
    set.warn(0, WARN_EVERY);
}

/// Slots whose thread never started, and those after them, have ended.
#[test]
fn slots_that_never_started_have_ended() {
    let set = set(3);
    set.not_started(1, Error::Config("no thread".to_owned()));
    let state = set.lock();
    assert!(matches!(state.phases[0], Phase::Making));
    assert!(matches!(state.phases[1..], [Phase::Ended, Phase::Ended]));
    assert_eq!(state.stop, Some(Stop::Failed));
}

/// Records each event's level, message and fields.
#[derive(Clone, Default)]
struct Logged(Arc<Mutex<Vec<String>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl Subscriber for Logged {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.0.lock().unwrap().push(line.0);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// The first error that stops the slots is logged with its slot; those that
/// follow from the stop aren't.
#[test]
fn a_failure_is_logged_with_its_slot() {
    crate::test_support::keep_a_second_dispatcher();
    let logged = Logged::default();
    let lines = logged.0.clone();
    tracing::subscriber::with_default(logged, || {
        let set = set(4);
        set.fail(3, Error::Accept(io::Error::other("no descriptors")));
        set.fail(1, Error::Config("stopped halfway".to_owned()));
    });
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    for part in ["ERROR", "a slot failed", "slot=\"api-3\"", "no descriptors"] {
        assert!(lines[0].contains(part), "{part}: {lines:?}");
    }
}
