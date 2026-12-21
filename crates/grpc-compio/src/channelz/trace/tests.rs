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
