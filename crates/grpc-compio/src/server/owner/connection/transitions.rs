use super::*;

impl ConnState {
    pub(super) fn idle_deadline(&self) -> Option<Instant> {
        let idle = self.limits.max_idle?;
        (self.idle_armed && self.open_calls == 0).then(|| later(self.idle_since, idle))
    }

    pub(super) fn start_serving(&mut self, now: Instant) {
        if self.phase != Phase::Handshaking {
            return;
        }
        self.phase = Phase::Serving;
        self.pinger = self.limits.keepalive.map(|config| Pinger {
            config,
            last_read: now,
            ping_sent: None,
        });
        self.idle_since = now;
        self.idle_armed = self.limits.max_idle.is_some();
        self.age_deadline = self.limits.max_age.map(|age| later(now, age));
    }

    /// Acts on every deadline that has passed by `now`.
    pub(super) fn expire(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.phase == Phase::Handshaking {
            if now >= self.handshake_deadline {
                self.close(CloseReason::HandshakeTimeout, out);
            }
            return;
        }
        if let Some(pinger) = &mut self.pinger
            && now >= pinger.deadline()
        {
            if pinger.ping_sent.is_some() {
                return self.close(CloseReason::KeepAliveTimeout, out);
            }
            pinger.ping_sent = Some(now);
            out.push(Action::SendPing);
        }
        if let Some(end) = self.drain_deadline
            && now >= end
        {
            return self.close(CloseReason::DrainGraceExpired, out);
        }
        if let Some(end) = self.shutdown_deadline
            && now >= end
        {
            return self.close(CloseReason::ShutdownGraceExpired, out);
        }
        if let Some(end) = self.final_deadline
            && now >= end
        {
            return self.close(CloseReason::GoAwayNotSent, out);
        }
        if let Some(ack) = self.goaway_ack_deadline
            && now >= ack
        {
            self.goaway_ack_deadline = None;
            out.push(Action::CloseWhenIdle);
        }
        if let Some(calm) = self.calm_deadline
            && now >= calm
        {
            return self.close(CloseReason::TooManyPings, out);
        }
        if let Some(grace) = self.grace_deadline
            && now >= grace
        {
            return self.close(CloseReason::AgeGraceExpired, out);
        }
        if let Some(age) = self.age_deadline
            && now >= age
        {
            self.age_deadline = None;
            // The grace runs even when something else started the drain.
            self.grace_deadline = self.limits.age_grace.map(|grace| later(now, grace));
            self.drain(DrainReason::Age, now, out);
        }
        if let Some(idle) = self.idle_deadline()
            && now >= idle
        {
            self.drain(DrainReason::Idle, now, out);
        }
    }

    /// Notes a ping from the client at `now`; whether it makes too many.
    pub(super) fn ping_too_soon(&mut self, calls_open: bool, now: Instant) -> bool {
        let Some(policy) = self.limits.ping_policy else {
            return false;
        };
        if !matches!(self.phase, Phase::Serving | Phase::Draining) || self.calm_deadline.is_some() {
            return false;
        }
        let least = if calls_open || policy.permit_without_stream {
            policy.min_time
        } else {
            IDLE_MIN_TIME
        };
        if let Some(last) = self.last_ping
            && now.saturating_duration_since(last) < least
        {
            self.ping_strikes += 1;
        }
        self.last_ping = Some(now);
        self.ping_strikes > MAX_PING_STRIKES
    }

    /// Sends GOAWAY ENHANCE_YOUR_CALM, and closes soon after.
    pub(super) fn too_many_pings(&mut self, now: Instant, out: &mut Vec<Action>) {
        self.idle_armed = false;
        self.phase = Phase::Draining;
        self.drain_reason = Some(DrainReason::TooManyPings);
        self.calm_deadline = Some(now + CALM_GRACE);
        out.push(Action::TooManyPings);
    }

    pub(super) fn drain(&mut self, reason: DrainReason, now: Instant, out: &mut Vec<Action>) {
        self.idle_armed = false;
        if self.phase != Phase::Serving {
            return;
        }
        self.phase = Phase::Draining;
        self.drain_reason = Some(reason);
        self.goaway_ack_deadline = Some(now + GOAWAY_ACK_WAIT);
        out.push(Action::GoAway(reason));
    }

    pub(super) fn close(&mut self, reason: CloseReason, out: &mut Vec<Action>) {
        self.phase = Phase::Closed;
        out.push(Action::Close(reason));
    }
}
