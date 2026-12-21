//! Exact event sequences for the subchannel state machine, with fake time.

use std::time::{Duration, Instant};

use super::*;

const MS: Duration = Duration::from_millis(1);
const SEC: Duration = Duration::from_secs(1);

/// A subchannel and a fake clock.
struct H {
    sc: Subchannel,
    start: Instant,
    now: Instant,
}

fn config() -> SubchannelConfig {
    SubchannelConfig {
        target: "10.0.0.1:50051".into(),
        connect_timeout: None,
        keep_alive: None,
        max_connections: 1,
        backoff: BackoffConfig {
            jitter: 0.0,
            ..BackoffConfig::default()
        },
        idle_extras: None,
    }
}

fn keep_alive(while_idle: bool) -> SubchannelConfig {
    SubchannelConfig {
        target: "10.0.0.1:50051".into(),
        keep_alive: Some(KeepAliveConfig {
            interval: 10 * SEC,
            timeout: 5 * SEC,
            while_idle,
            max_pings_without_data: 0,
        }),
        ..config()
    }
}

fn scaling(max: usize) -> SubchannelConfig {
    SubchannelConfig {
        target: "10.0.0.1:50051".into(),
        max_connections: max,
        ..config()
    }
}

fn show(action: &Action) -> String {
    match action {
        Action::Dial { conn } => format!("dial {conn}"),
        Action::CancelDial { conn } => format!("cancel {conn}"),
        Action::SendPing { conn } => format!("ping {conn}"),
        Action::Close { conn, status } => {
            format!("close {conn}: {:?} {}", status.code(), status.message())
        }
        Action::Publish => "publish".into(),
        Action::State(state) => format!("state {}", show_state(state)),
    }
}

fn show_state(state: &SubchannelState) -> String {
    match state {
        SubchannelState::Idle => "idle".into(),
        SubchannelState::Connecting => "connecting".into(),
        SubchannelState::Ready => "ready".into(),
        SubchannelState::TransientFailure(status) => format!("failure: {}", status.message()),
    }
}

impl H {
    fn new(config: SubchannelConfig) -> Self {
        let start = Instant::now();
        H {
            sc: Subchannel::new(config, 1),
            start,
            now: start,
        }
    }

    fn ev(&mut self, event: Event) -> Vec<String> {
        let mut out = Vec::new();
        self.sc.handle(event, self.now, &mut out);
        out.iter().map(show).collect()
    }

    /// Moves the clock on by `by` and ticks.
    fn advance(&mut self, by: Duration) -> Vec<String> {
        self.now += by;
        self.ev(Event::Tick)
    }

    /// The next deadline, from the start.
    fn timeout(&self) -> Option<Duration> {
        self.sc.poll_timeout().map(|t| t - self.start)
    }

    fn elapsed(&self) -> Duration {
        self.now - self.start
    }

    fn done(&mut self, conn: ConnId) -> Vec<String> {
        self.ev(Event::DialDone {
            conn,
            result: Ok(()),
        })
    }

    fn fail(&mut self, conn: ConnId, why: &str) -> Vec<String> {
        self.ev(Event::DialDone {
            conn,
            result: Err(Status::unavailable(why)),
        })
    }

    fn open(&mut self, conn: ConnId) -> Vec<String> {
        self.ev(Event::StreamOpened { conn })
    }

    fn end(&mut self, conn: ConnId) -> Vec<String> {
        self.ev(Event::StreamClosed { conn })
    }

    fn limit(&mut self, conn: ConnId, limit: u32) -> Vec<String> {
        self.ev(Event::StreamLimit {
            conn,
            limit: Some(limit),
        })
    }

    /// Connects conn 1.
    fn ready(config: SubchannelConfig) -> Self {
        let mut h = H::new(config);
        assert_eq!(h.ev(Event::Connect), ["dial 1", "state connecting"]);
        assert_eq!(h.done(1), ["publish", "state ready"]);
        h
    }

    fn usable(&self) -> Vec<ConnId> {
        self.sc.usable().collect()
    }
}

mod dialing;
mod goaway_and_scaling;
mod idle_extras;
mod keep_alive;
mod metrics;
