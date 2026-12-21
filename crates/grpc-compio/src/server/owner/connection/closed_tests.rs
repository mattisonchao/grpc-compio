//! Events that find nothing to act on: a shutdown or drain asked of a
//! connection already closed, and keep-alive news on a connection that
//! pings nobody.

use std::time::{Duration, Instant};

use super::*;

fn limits() -> Limits {
    Limits {
        handshake_timeout: Duration::from_secs(120),
        keepalive: None,
        max_idle: None,
        max_age: None,
        age_grace: None,
        ping_policy: None,
    }
}

fn handle(state: &mut ConnState, event: Event, now: Instant) -> Vec<Action> {
    let mut out = Vec::new();
    state.handle(event, now, &mut out);
    out
}

/// Closed before its handshake (the shutdown), then told to shut down or
/// drain again, with and without a limit: nothing more happens.
#[test]
fn a_closed_connection_ignores_shutdowns_and_drains() {
    let now = Instant::now();
    let mut state = ConnState::new(limits(), now);
    let closing = handle(&mut state, Event::ShutdownRequested(None), now);
    assert!(!closing.is_empty(), "closed before its handshake");
    assert_eq!(state.phase(), Phase::Closed);
    for event in [
        Event::ShutdownRequested(None),
        Event::ShutdownRequested(Some(Duration::from_secs(1))),
        Event::DrainRequested(None),
        Event::DrainRequested(Some(Duration::from_secs(1))),
    ] {
        assert_eq!(handle(&mut state, event, now), [], "{event:?}");
        assert_eq!(state.phase(), Phase::Closed);
    }
    assert_eq!(state.poll_timeout(), None);
}

/// Without keep-alive there is no pinger: reads and pongs change nothing.
#[test]
fn without_keepalive_reads_and_pongs_change_nothing() {
    let now = Instant::now();
    let mut state = ConnState::new(limits(), now);
    assert_eq!(handle(&mut state, Event::Handshaken, now), []);
    let later = now + Duration::from_secs(5);
    assert_eq!(handle(&mut state, Event::Read(later), later), []);
    assert_eq!(handle(&mut state, Event::PongReceived, later), []);
    assert!(!state.ping_outstanding());
    assert_eq!(state.phase(), Phase::Serving);
}
