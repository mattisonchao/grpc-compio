use super::*;

impl Call {
    /// Attempt `attempt` (the primary one, or `others[index]`) has a head,
    /// or failed before one.
    pub(super) fn on_attempt_head(
        &mut self,
        attempt: u32,
        head: Result<Head, Status>,
        index: Option<usize>,
    ) -> Poll<Polled> {
        let retrying = self.retrying.as_mut().expect("retrying");
        let (head, failure) = match head {
            // Headers, or Trailers-Only with OK: the call commits to it.
            Ok(head) if !head.end_stream || trailers_only_ok(&head.headers) => {
                let actions = retrying.attempts.on_headers(attempt);
                return self.apply_polled(actions, Some(head));
            }
            Ok(head) => {
                let status =
                    Status::from_header_map(&head.headers).unwrap_or_else(missing_grpc_status);
                let failure = Failure {
                    status,
                    reached: Reached::Server,
                };
                (Some(head), failure)
            }
            Err(status) => {
                let refused = match index {
                    None => self.stream.refused(),
                    Some(i) => match &retrying.others[i].1 {
                        Other::Open(stream) => stream.refused(),
                        Other::Opening(_) => false, // coverage: unreachable (the head loop visits only open attempts)
                    },
                };
                let reached = if refused {
                    Reached::Unprocessed
                } else {
                    Reached::Server
                };
                (None, Failure { status, reached })
            }
        };
        // The attempt is over.
        match index {
            None => retrying.primary = None,
            Some(i) => {
                retrying.others.remove(i);
            }
        }
        let ended = failure.status.clone();
        #[cfg(compio_sim)]
        timing_ended(&self.timing, attempt, &ended);
        let actions = retrying.decide(|a, ctx| a.on_failed(attempt, failure, rt::now(), ctx));
        self.attempt_ended(attempt, &ended, &actions);
        if let (None, Some(head)) = (index, head)
            && actions.iter().any(|a| matches!(a, Action::Fail(_)))
        {
            // The call fails with this Trailers-Only answer: it is the
            // call's response, trailers and all.
            self.drop_attempts();
            return Poll::Ready(Polled::Head(head));
        }
        self.apply_polled(actions, None)
    }

    /// Reports the end of an attempt the call goes on from, given what the
    /// owner decided after it. An attempt the call fails with ends with the
    /// call, which reports it.
    pub(super) fn attempt_ended(&mut self, attempt: u32, status: &Status, actions: &[Action]) {
        if let Some(trace) = &mut self.trace {
            trace.end_attempt(attempt, status);
        }
        if actions.iter().any(|a| matches!(a, Action::Fail(_))) {
            return;
        }
        let transparent_retry = actions.iter().any(|a| {
            matches!(
                a,
                Action::Start {
                    transparent: true,
                    ..
                }
            )
        });
        self.tap(|tap| tap.on_attempt_end(status, transparent_retry));
    }

    /// Carries out `actions`. With `head`, the attempt that gave it is the
    /// one committed to, and the call goes on with it.
    pub(super) fn apply_polled(
        &mut self,
        actions: Vec<Action>,
        head: Option<Head>,
    ) -> Poll<Polled> {
        self.apply(actions);
        if let Some(status) = &self.status {
            return Poll::Ready(Polled::Failed(status.clone()));
        }
        match head {
            Some(head) if self.retrying.is_none() => Poll::Ready(Polled::Head(head)),
            _ => Poll::Pending,
        }
    }

    /// Carries out the owner's actions.
    pub(super) fn apply(&mut self, actions: Vec<Action>) {
        for action in actions {
            let Some(retrying) = &mut self.retrying else {
                return; // coverage: unreachable (callers run only while retrying)
            };
            match action {
                Action::Start {
                    attempt,
                    previous,
                    transparent,
                } => {
                    tracing::debug!(attempt, "starting another attempt");
                    #[cfg(compio_sim)]
                    if let Some(timing) = &self.timing {
                        use crate::rt::sim::timing::AttemptKind;
                        let kind = match (transparent, retrying.attempts.is_hedging()) {
                            (true, _) => AttemptKind::Transparent,
                            (false, true) => AttemptKind::Hedge,
                            (false, false) => AttemptKind::Retry,
                        };
                        timing.attempt(attempt, previous, kind);
                    }
                    let span = match &mut self.trace {
                        Some(trace) => trace.start_attempt(attempt, previous, transparent),
                        None => Span::none(),
                    };
                    // The attempt's pick and connection are its span's.
                    let opening: OpenFuture = Box::pin(retrying.open(previous).instrument(span));
                    #[cfg(compio_sim)]
                    let opening = attempt_fault(opening, retrying.uri.path());
                    retrying.others.push((attempt, Other::Opening(opening)));
                }
                Action::Cancel { attempt } => {
                    if retrying.primary == Some(attempt) {
                        self.stream.reset(Reset::Cancel);
                        retrying.primary = None;
                        self.outbox.clear();
                    } else if let Some(i) = retrying.others.iter().position(|(a, _)| *a == attempt)
                        && let (_, Other::Open(mut stream)) = retrying.others.remove(i)
                    {
                        stream.reset(Reset::Cancel);
                    }
                    let lost = Status::cancelled("another attempt won");
                    #[cfg(compio_sim)]
                    timing_ended(&self.timing, attempt, &lost);
                    if let Some(trace) = &mut self.trace {
                        trace.end_attempt(attempt, &lost);
                    }
                    self.tap(|tap| tap.on_attempt_end(&lost, false));
                }
                Action::Commit { attempt } => self.commit(attempt),
                Action::Fail(status) => {
                    self.drop_attempts();
                    self.fail(status);
                }
            }
        }
    }

    /// The call commits to `attempt`: it becomes `Call::stream` if it isn't
    /// already, and the retry state goes.
    pub(super) fn commit(&mut self, attempt: u32) {
        let Some(mut retrying) = self.retrying.take() else {
            return; // coverage: unreachable (commit runs only while retrying)
        };
        if retrying.primary != Some(attempt) {
            let position = retrying.others.iter().position(|(a, _)| *a == attempt);
            match position.map(|i| retrying.others.remove(i).1) {
                Some(Other::Open(stream)) => {
                    if let Some(trace) = &mut self.trace {
                        trace.set_current(attempt);
                    }
                    // Everything sent so far went to it directly.
                    self.stream.reset(Reset::Cancel);
                    self.stream = stream;
                    self.outbox.clear();
                    if self.sending == Sending::Open && retrying.buffer.is_closed() {
                        self.sending = Sending::Closed; // coverage: unreachable (only close_send closes the buffer, and it never leaves sending open)
                    }
                }
                _ => {
                    // Not open yet, and the buffer that would have filled
                    // it is gone.
                    self.retrying = Some(retrying);
                    self.drop_attempts();
                    self.fail(Status::unavailable(
                        "the request outgrew the retry buffer before an attempt could take it",
                    ));
                    return;
                }
            }
        }
        self.retrying = Some(retrying);
        self.drop_attempts();
    }

    /// A new primary attempt: the buffered request goes out on it.
    pub(super) fn replay_on_primary(&mut self, cx: &mut Context<'_>) {
        let Some(retrying) = &self.retrying else {
            return; // coverage: unreachable (replay runs right after the primary is set, while retrying)
        };
        let closed = retrying.buffer.is_closed();
        self.outbox.clear();
        let mut sizes = Vec::new();
        for (message, compressed) in retrying.buffer.messages() {
            if self.outbox.push(message.clone(), *compressed).is_err() {
                break; // coverage: unreachable (the outbox refuses only a message over 4 GiB)
            }
            sizes.push((message.len(), *compressed));
        }
        // Sent anew on this attempt.
        for (size, compressed) in sizes {
            self.tap(|tap| tap.on_message_sent(size));
            if let Some(trace) = &mut self.trace {
                trace.message_sent(MessageSize::new(None, size, compressed));
            }
        }
        if closed {
            self.sending = Sending::Open;
            self.close_send();
        } else if self.sending == Sending::Open {
            // The sender may be waiting for its next message: start this.
            let _ = self.poll_flush(cx);
        } // coverage: unreachable (invariant: while retrying, sending leaves Open only through close_send, which closes the buffer first, or stop_sending as the call ends, so an open buffer means sending is Open (#185))
    }
}

/// Whether a Trailers-Only head says `OK`.
pub(super) fn trailers_only_ok(headers: &HeaderMap) -> bool {
    Status::from_header_map(headers).is_some_and(|s| s.code() == Code::Ok)
}

/// Records attempt `attempt`'s end with `status` in compio-sim's timing
/// records (`rt::sim::timing`), when one is taken. A function of the field,
/// so the call's retry state can stay borrowed.
#[cfg(compio_sim)]
pub(super) fn timing_ended(
    timing: &Option<crate::rt::sim::timing::CallTiming>,
    attempt: u32,
    status: &Status,
) {
    if let Some(timing) = timing {
        timing.ended(attempt, status);
    }
}
