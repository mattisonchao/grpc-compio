use super::*;

impl Subchannel {
    /// Closes `conn` if it is draining and its last stream has ended.
    pub(super) fn close_if_drained(&mut self, conn: ConnId, out: &mut Vec<Action>) {
        if self
            .up_mut(conn)
            .is_some_and(|up| up.draining && up.streams == 0)
        {
            self.remove(conn);
            out.push(Action::Close {
                conn,
                status: drained_status(),
            });
        }
    }

    pub(super) fn connect(&mut self, now: Instant, out: &mut Vec<Action>) {
        if !self.live() && !self.in_backoff(now) {
            self.dial(now, out);
        }
    }

    pub(super) fn stop_connecting(&mut self, out: &mut Vec<Action>) {
        self.conns.retain(|conn| match conn.phase {
            Phase::Dialing { .. } => {
                out.push(Action::CancelDial { conn: conn.id });
                false
            }
            Phase::Up(_) => true,
        });
    }

    /// A connection is up and takes calls, or one is being dialed. A
    /// draining connection doesn't count: it only finishes its calls.
    pub(super) fn live(&self) -> bool {
        self.conns.iter().any(|c| match &c.phase {
            Phase::Dialing { .. } => true,
            Phase::Up(up) => !up.draining,
        })
    }

    pub(super) fn stream_wanted(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.conns.is_empty() {
            return self.connect(now, out);
        }
        let mut usable = 0;
        for conn in &self.conns {
            match &conn.phase {
                // One dial at a time.
                Phase::Dialing { .. } => return,
                Phase::Up(up) if !up.draining => {
                    if up.streams < up.limit {
                        return;
                    }
                    usable += 1;
                }
                Phase::Up(_) => {}
            }
        }
        let open = self.conns.len();
        let waited = self.scale_after.is_none_or(|after| now >= after);
        if usable > 0 && open < self.config.max_connections && waited {
            self.dial(now, out);
        } else if usable == 0 && !self.in_backoff(now) {
            // Only draining connections are left.
            self.dial(now, out);
        }
    }

    pub(super) fn dial(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.drained {
            return;
        }
        let conn = self.next_id;
        self.next_id += 1;
        let timeout = self.dial_timeout();
        self.conns.push(Conn {
            id: conn,
            phase: Phase::Dialing {
                deadline: later(now, timeout),
                timeout,
            },
        });
        out.push(Action::Dial { conn });
    }

    /// How long the next dial may take: the connect timeout set, else as
    /// gRPC's connection backoff, the longer of [`MIN_CONNECT_TIMEOUT`] and
    /// the wait a failure of this dial would back off for.
    pub(super) fn dial_timeout(&self) -> Duration {
        self.config
            .connect_timeout
            .unwrap_or_else(|| MIN_CONNECT_TIMEOUT.max(self.backoff.peek_delay()))
    }

    pub(super) fn dial_succeeded(&mut self, conn: ConnId, now: Instant, out: &mut Vec<Action>) {
        let ping = match self.keep_alive_interval {
            Some(interval) => Ping::Due(later(now, interval)),
            None => Ping::Off,
        };
        let Some(c) = self.conns.iter_mut().find(|c| c.id == conn) else {
            // Dialed after it was given up (closed, or timed out).
            out.push(Action::Close {
                conn,
                status: Status::cancelled("the subchannel was closed"),
            });
            return;
        };
        if !matches!(c.phase, Phase::Dialing { .. }) {
            return;
        }
        c.phase = Phase::Up(Up {
            streams: 0,
            limit: u32::MAX,
            draining: false,
            ping,
            pings_without_data: 0,
            idle_since: now,
            disconnect: None,
        });
        self.backoff.reset();
        self.failure = None;
        self.scale_after = None;
        self.changed = true;
        self.metrics.push(ConnMetric::Connected);
    }

    pub(super) fn dial_failed(&mut self, status: Status, now: Instant) {
        self.metrics.push(ConnMetric::ConnectFailed);
        let delay = self.backoff.next_delay();
        if self.usable().next().is_some() {
            // An extra connection: keep using the ones that are up, and
            // wait before trying another.
            self.scale_after = Some(later(now, delay));
        } else if !self.live() {
            // Nothing takes calls (draining connections only finish
            // theirs): the subchannel is in transient failure.
            self.failure = Some((later(now, delay), status));
        } // coverage: unreachable (invariant: one dial at a time (connect dials only when nothing is live, stream_wanted not while one dials), so a failed dial with no usable connection leaves nothing live (#185))
    }

    pub(super) fn go_away(&mut self, conn: ConnId, too_many_pings: bool, out: &mut Vec<Action>) {
        if too_many_pings && let Some(interval) = &mut self.keep_alive_interval {
            *interval = interval.saturating_mul(2);
        }
        let Some(up) = self.up_mut(conn) else { return };
        if up.draining {
            return;
        }
        up.draining = true;
        up.ping = Ping::Off;
        let idle = up.streams == 0;
        self.changed = true;
        if idle {
            self.remove(conn);
            out.push(Action::Close {
                conn,
                status: drained_status(),
            });
        }
    }

    pub(super) fn close_all(&mut self, status: Status, out: &mut Vec<Action>) {
        for conn in self.conns.drain(..) {
            match conn.phase {
                Phase::Dialing { .. } => out.push(Action::CancelDial { conn: conn.id }),
                Phase::Up(up) => {
                    if !up.draining {
                        self.changed = true;
                    }
                    let reason = up.disconnect.unwrap_or(Disconnect::Shutdown);
                    self.metrics.push(ConnMetric::Disconnected(reason));
                    out.push(Action::Close {
                        conn: conn.id,
                        status: status.clone(),
                    });
                }
            }
        }
        self.failure = None;
        self.scale_after = None;
        self.backoff.reset();
    }

    pub(super) fn drain(&mut self, out: &mut Vec<Action>) {
        self.drained = true;
        self.failure = None;
        let mut changed = false;
        self.conns.retain_mut(|conn| match &mut conn.phase {
            Phase::Dialing { .. } => {
                out.push(Action::CancelDial { conn: conn.id });
                false
            }
            Phase::Up(up) => {
                if !up.draining {
                    up.draining = true;
                    up.ping = Ping::Off;
                    changed = true;
                }
                let reason = *up.disconnect.get_or_insert(Disconnect::Shutdown);
                if up.streams > 0 {
                    return true;
                }
                self.metrics.push(ConnMetric::Disconnected(reason));
                out.push(Action::Close {
                    conn: conn.id,
                    status: drained_status(),
                });
                false
            }
        });
        self.changed |= changed;
    }

    pub(super) fn tick(&mut self, now: Instant, out: &mut Vec<Action>) {
        let mut i = 0;
        while i < self.conns.len() {
            let conn = &mut self.conns[i];
            let id = conn.id;
            match &mut conn.phase {
                Phase::Dialing { deadline, timeout } if *deadline <= now => {
                    let timeout = *timeout;
                    self.conns.remove(i);
                    out.push(Action::CancelDial { conn: id });
                    let status = Status::unavailable(format!(
                        "timed out connecting to {} after {} ms",
                        self.config.target,
                        timeout.as_millis()
                    ));
                    self.dial_failed(status, now);
                    continue;
                }
                Phase::Up(up) => match up.ping {
                    Ping::Due(at) if at <= now => {
                        let keep_alive = self.config.keep_alive;
                        let wanted = up.streams > 0 || keep_alive.is_some_and(|k| k.while_idle);
                        let max = keep_alive.map_or(0, |k| k.max_pings_without_data);
                        if wanted && (max == 0 || up.pings_without_data < max) {
                            let wait = keep_alive.map_or(Duration::ZERO, |k| k.timeout);
                            up.ping = Ping::Awaiting(later(now, wait));
                            up.pings_without_data += 1;
                            out.push(Action::SendPing { conn: id });
                        } else {
                            // Nothing to keep alive, or too many PINGs
                            // without data (C++'s limit): look again an
                            // interval later. (A driver can't cheaply see
                            // each stream open or write, so there is no
                            // waking on one.)
                            let interval = self.keep_alive_interval.unwrap_or_default();
                            up.ping = Ping::Due(later(now, interval));
                        }
                    }
                    Ping::Awaiting(at) if at <= now => {
                        if !up.draining {
                            self.changed = true;
                        } // coverage: unreachable (invariant: go_away and drain set a draining connection's ping to Off, which nothing leaves, so it never awaits a PING (#185))
                        let reason = up.disconnect.unwrap_or(Disconnect::TimedOut);
                        self.metrics.push(ConnMetric::Disconnected(reason));
                        self.conns.remove(i);
                        let wait = self.config.keep_alive.map_or(Duration::ZERO, |k| k.timeout);
                        out.push(Action::Close {
                            conn: id,
                            status: keep_alive_failed(wait),
                        });
                        continue;
                    }
                    _ => {}
                },
                Phase::Dialing { .. } => {}
            }
            i += 1;
        }
        let idle: Vec<ConnId> = self
            .idle_extras()
            .filter(|(_, at)| *at <= now)
            .map(|(conn, _)| conn)
            .collect();
        for conn in idle {
            self.remove(conn);
            out.push(Action::Close {
                conn,
                status: Status::unavailable("the connection was idle"),
            });
        }
    }

    /// Emits `Publish` and `State` for what changed.
    pub(super) fn settle(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self
            .failure
            .as_ref()
            .is_some_and(|(until, _)| *until <= now)
        {
            self.failure = None;
        }
        if std::mem::take(&mut self.changed) {
            out.push(Action::Publish);
        }
        let state = if self.usable().next().is_some() {
            SubchannelState::Ready
        } else if self
            .conns
            .iter()
            .any(|c| matches!(c.phase, Phase::Dialing { .. }))
        {
            SubchannelState::Connecting
        } else if let Some((_, status)) = &self.failure {
            SubchannelState::TransientFailure(status.clone())
        } else {
            SubchannelState::Idle
        };
        if std::mem::discriminant(&state) != std::mem::discriminant(&self.state) {
            self.state = state.clone();
            out.push(Action::State(state));
        }
    }

    pub(super) fn in_backoff(&self, now: Instant) -> bool {
        self.failure.as_ref().is_some_and(|(until, _)| now < *until)
    }

    #[cfg(test)]
    pub(super) fn find(&self, conn: ConnId) -> Option<&Conn> {
        self.conns.iter().find(|c| c.id == conn)
    }

    pub(super) fn up_mut(&mut self, conn: ConnId) -> Option<&mut Up> {
        match &mut self.conns.iter_mut().find(|c| c.id == conn)?.phase {
            Phase::Up(up) => Some(up),
            Phase::Dialing { .. } => None,
        }
    }

    /// Removes `conn` if it is being dialed.
    pub(super) fn remove_dialing(&mut self, conn: ConnId) -> bool {
        match self.conns.iter().position(|c| c.id == conn) {
            Some(i) if matches!(self.conns[i].phase, Phase::Dialing { .. }) => {
                self.conns.remove(i);
                true
            }
            _ => false,
        }
    }

    /// Removes an open `conn`, counting its disconnection with the first
    /// reason it got (`unknown` without one).
    pub(super) fn remove(&mut self, conn: ConnId) -> bool {
        let Some(i) = self.conns.iter().position(|c| c.id == conn) else {
            return false;
        };
        if let Phase::Up(up) = &self.conns[i].phase {
            if !up.draining {
                self.changed = true;
            }
            let reason = up.disconnect.unwrap_or(Disconnect::Unknown);
            self.metrics.push(ConnMetric::Disconnected(reason));
        } // coverage: unreachable (invariant: remove is called with an open connection (up_mut, idle_extras) or one already gone; a dialing one goes through remove_dialing (#185))
        self.conns.remove(i);
        true
    }
}

/// The status a drained connection closes with; no call is left to see it.
pub(super) fn drained_status() -> Status {
    Status::unavailable("the connection drained")
}

/// The status of calls on a connection keep-alive closed.
pub(crate) fn keep_alive_failed(timeout: Duration) -> Status {
    Status::unavailable(format!(
        "keepalive ping not acknowledged within {} ms",
        timeout.as_millis()
    ))
}
