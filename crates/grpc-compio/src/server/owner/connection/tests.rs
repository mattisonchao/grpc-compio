use std::time::{Duration, Instant};

use super::*;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn limits() -> Limits {
    Limits {
        handshake_timeout: secs(120),
        keepalive: None,
        max_idle: None,
        max_age: None,
        age_grace: None,
        ping_policy: None,
    }
}

/// A connection under test, with a fake clock that starts at `t0`.
struct Harness {
    state: ConnState,
    t0: Instant,
    now: Instant,
    out: Vec<Action>,
}

impl Harness {
    fn new(limits: Limits) -> Self {
        let t0 = Instant::now();
        Harness {
            state: ConnState::new(limits, t0),
            t0,
            now: t0,
            out: Vec::new(),
        }
    }

    /// Handshaken at `t0`.
    fn serving(limits: Limits) -> Self {
        let mut h = Harness::new(limits);
        assert_eq!(h.event(Event::Handshaken), []);
        h
    }

    fn at(&self, offset: Duration) -> Instant {
        self.t0 + offset
    }

    fn event(&mut self, event: Event) -> Vec<Action> {
        self.out.clear();
        self.state.handle(event, self.now, &mut self.out);
        self.out.clone()
    }

    /// Moves the clock to `t0 + offset` and fires the timer there.
    fn tick(&mut self, offset: Duration) -> Vec<Action> {
        let now = self.at(offset);
        assert!(now >= self.now, "time goes forward");
        self.now = now;
        self.event(Event::Timer)
    }

    /// Moves the clock to `t0 + offset` without any event.
    fn advance(&mut self, offset: Duration) {
        self.now = self.at(offset);
    }

    /// Runs the timer every time `poll_timeout` says to, until `until`;
    /// returns every action with the time it came at.
    fn run_until(&mut self, until: Duration) -> Vec<(Duration, Action)> {
        let mut seen = Vec::new();
        while let Some(deadline) = self.state.poll_timeout() {
            if deadline > self.at(until) {
                break;
            }
            let offset = deadline.max(self.now) - self.t0;
            for action in self.tick(offset) {
                seen.push((offset, action));
            }
        }
        self.advance(until.max(self.now - self.t0));
        seen
    }

    fn timeout(&self) -> Option<Duration> {
        self.state.poll_timeout().map(|t| t - self.t0)
    }
}

fn keepalive(interval: u64, timeout: u64) -> Limits {
    Limits {
        keepalive: Some(KeepAlive {
            interval: secs(interval),
            timeout: secs(timeout),
        }),
        ..limits()
    }
}

fn policy(min_time: u64, permit_without_stream: bool) -> Limits {
    Limits {
        ping_policy: Some(PingPolicy {
            min_time: secs(min_time),
            permit_without_stream,
        }),
        ..limits()
    }
}

mod drains;
mod lifecycle;
mod pings;
