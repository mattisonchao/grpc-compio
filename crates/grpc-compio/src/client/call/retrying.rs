//! A call's attempts before it commits to one: retries, hedged attempts and
//! transparent retries (gRFC A6), carried out on the call's own polls.
//!
//! [`Attempts`] decides; this module runs its decisions. `Call::stream`
//! carries the primary attempt, the one the request is sent on through the
//! outbox with flow control. Other attempts (hedged ones, and the next
//! attempt while it opens) sit in [`Retrying::others`]: once open, they are
//! sent the buffered request straight away, which the per-call buffer limit
//! keeps small. When the primary attempt fails, the next one to open takes
//! its place and replays the buffer through the outbox.
//!
//! The response side polls every attempt's head (and the timer, and the
//! attempts being opened) until the call commits: then the committed
//! attempt becomes `Call::stream` and the rest are cancelled, and the call
//! goes on as one stream.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Uri};

use super::{Call, Reopen, Sending, missing_grpc_status};
use crate::client::attempts::{Action, Attempts, Ctx, Failure, Policy, Reached};
use crate::client::replay::ReplayBuffer;
use crate::client::service_config::RetryThrottler;
use crate::client::transport::{CallStream, Head, OpenFuture, Reset};
use crate::codec::Outbox;
use crate::trace::MessageSize;
use crate::{Code, Status, rt};
use tracing::{Instrument, Span};

/// The header that tells the server how many attempts came before.
const PREVIOUS_ATTEMPTS: &str = "grpc-previous-rpc-attempts";

/// A channel's retry throttling, shared by its calls on one core. Each
/// read-update-write happens in one synchronous step.
pub(crate) type Throttle = Rc<Cell<Option<RetryThrottler>>>;

/// How a call makes more attempts.
pub(crate) struct RetryOptions {
    /// Opens another attempt, on a connection picked anew.
    pub(crate) reopen: Rc<dyn Reopen>,
    /// The head the first attempt was opened with.
    pub(crate) uri: Uri,
    pub(crate) headers: HeaderMap,
    pub(crate) policy: Policy,
    pub(crate) buffer: ReplayBuffer,
    pub(crate) throttle: Throttle,
}

/// An attempt other than the primary one.
enum Other {
    Opening(OpenFuture),
    Open(Box<dyn CallStream>),
}

type Sleep = Pin<Box<dyn Future<Output = ()>>>;

/// A call that hasn't committed to an attempt yet.
pub(super) struct Retrying {
    attempts: Attempts,
    reopen: Rc<dyn Reopen>,
    uri: Uri,
    headers: HeaderMap,
    buffer: ReplayBuffer,
    throttle: Throttle,
    /// The attempt `Call::stream` carries, while it is in flight.
    primary: Option<u32>,
    others: Vec<(u32, Other)>,
    timer: Option<(Instant, Sleep)>,
}

impl Retrying {
    /// The retry state of a call whose first attempt is already open.
    pub(super) fn new(options: RetryOptions) -> Self {
        let mut attempts = Attempts::new(options.policy);
        // The first attempt is the stream the call was made with.
        let first = attempts.start(rt::now());
        debug_assert!(matches!(
            first.as_slice(),
            [Action::Start {
                attempt: 0,
                previous: 0,
                transparent: false
            }]
        ));
        Retrying {
            attempts,
            reopen: options.reopen,
            uri: options.uri,
            headers: options.headers,
            buffer: options.buffer,
            throttle: options.throttle,
            primary: Some(0),
            others: Vec::new(),
            timer: None,
        }
    }

    /// Asks the owner, with the channel's throttler and fresh jitter.
    fn decide(&mut self, f: impl FnOnce(&mut Attempts, Ctx<'_>) -> Vec<Action>) -> Vec<Action> {
        let mut throttler = self.throttle.get();
        let ctx = Ctx {
            throttler: throttler.as_mut(),
            jitter: jitter(),
        };
        let actions = f(&mut self.attempts, ctx);
        self.throttle.set(throttler);
        actions
    }

    /// Opens attempt `attempt`, telling the server of the attempts before.
    fn open(&self, previous: u32) -> OpenFuture {
        let mut head = Request::new(());
        *head.method_mut() = Method::POST;
        *head.uri_mut() = self.uri.clone();
        *head.headers_mut() = self.headers.clone();
        if previous > 0 {
            head.headers_mut()
                .insert(PREVIOUS_ATTEMPTS, HeaderValue::from(previous));
        }
        self.reopen.reopen(head)
    }
}

/// `grpc.client.attempt`, under compio-sim: a fault rule can fail the
/// attempt before it opens its stream (as if the server had answered with
/// the status), or delay it.
#[cfg(compio_sim)]
fn attempt_fault(opening: OpenFuture, path: &str) -> OpenFuture {
    use crate::rt::sim::fault::{self, Fault, Site};
    match fault::hit(Site::ClientAttempt, Some(path)) {
        Some(Fault::Status(status)) => Box::pin(async move { Err(status) }),
        Some(Fault::Delay(delay)) => Box::pin(async move {
            // compio's own timer: `rt::sleep` is the `grpc.timer` site.
            compio::time::sleep(delay).await;
            opening.await
        }),
        _ => opening,
    }
}

/// A uniform random number in `[0, 1)`, from the top 53 bits.
fn jitter() -> f64 {
    (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// Sends the whole buffered request on `stream`, back to back: the transport
/// holds what it can't send yet.
fn send_buffered(
    stream: &mut dyn CallStream,
    buffer: &ReplayBuffer,
    sent: &mut impl FnMut(MessageSize),
) {
    let mut outbox = Outbox::default();
    for (message, compressed) in buffer.messages() {
        if outbox.push(message.clone(), *compressed).is_err() {
            return; // coverage: unreachable (the outbox refuses only a message over 4 GiB)
        }
        sent(MessageSize::new(None, message.len(), *compressed));
        while let Some(chunk) = outbox.pop() {
            if stream.send_data(chunk).is_err() {
                return;
            }
        }
    }
    if buffer.is_closed() {
        stream.close_send();
    }
}

/// What polling the attempts came to.
enum Polled {
    /// The call committed to an attempt: its head, now `Call::stream`'s.
    Head(Head),
    /// The call failed.
    Failed(Status),
}

impl Call {
    /// Keeps a request message for replay, and sends it on the other open
    /// attempts. Returns whether it goes to the primary attempt's outbox
    /// too (it doesn't while no primary attempt is in flight).
    pub(super) fn buffer_message(&mut self, message: &Bytes, compressed: bool) -> bool {
        let Some(retrying) = &mut self.retrying else {
            return true;
        };
        if retrying.buffer.push(message, compressed).is_err() {
            tracing::debug!("the request outgrew the retry buffer; committing");
            let actions = retrying.attempts.on_buffer_overflow(rt::now());
            self.apply(actions);
            // Committed (the message goes to the committed attempt) or
            // failed (the send fails on the call's status).
            return true;
        }
        let mut outbox = Outbox::default();
        for (_, other) in &mut retrying.others {
            if let Other::Open(stream) = other
                && outbox.push(message.clone(), compressed).is_ok()
            {
                while let Some(chunk) = outbox.pop() {
                    let _ = stream.send_data(chunk);
                }
            }
        }
        retrying.primary.is_some()
    }

    /// Whether the call has no primary attempt in flight, so the outbox has
    /// nowhere to go: what was queued is in the replay buffer.
    pub(super) fn awaiting_attempt(&self) -> bool {
        self.retrying.as_ref().is_some_and(|r| r.primary.is_none())
    }

    /// Whether a failed send on the primary attempt is left to the response
    /// side: before the call commits, another attempt may replay it.
    pub(super) fn retries_sends(&self) -> bool {
        self.retrying.is_some()
    }

    /// The request has ended: other open attempts end theirs, and a replay
    /// ends it too.
    pub(super) fn close_buffered(&mut self) {
        if let Some(retrying) = &mut self.retrying
            && !retrying.buffer.is_closed()
        {
            retrying.buffer.close();
            for (_, other) in &mut retrying.others {
                if let Other::Open(stream) = other {
                    stream.close_send();
                }
            }
        }
    }

    /// Cancels every attempt but the primary one, and forgets the retry
    /// state, keeping what the attempts came to: the call has ended or
    /// committed.
    pub(super) fn drop_attempts(&mut self) {
        if let Some(retrying) = self.retrying.take() {
            self.retry_stats = retrying.attempts.stats(rt::now);
            for (_, other) in retrying.others {
                if let Other::Open(mut stream) = other {
                    stream.reset(Reset::Cancel);
                }
            }
        }
    }

    /// Polls the attempts until the call commits (giving the committed
    /// attempt's head) or fails.
    pub(super) fn poll_attempts(&mut self, cx: &mut Context<'_>) -> Poll<Result<Head, Status>> {
        loop {
            if self.retrying.is_none() {
                // Committed while sending (the buffer overflowed): the
                // primary attempt carries the call now.
                return self.stream.poll_head(cx, false); // coverage: unreachable (race: the buffer overflows, committing the call, while attempts are still being polled)
            }
            match self.poll_step(cx) {
                None => return Poll::Pending,
                Some(Poll::Pending) => {}
                Some(Poll::Ready(Polled::Head(head))) => return Poll::Ready(Ok(head)),
                Some(Poll::Ready(Polled::Failed(status))) => return Poll::Ready(Err(status)),
            }
        }
    }

    /// One step of the attempts: `None` if nothing moved, `Some(Pending)`
    /// if something did and the loop should look again.
    fn poll_step(&mut self, cx: &mut Context<'_>) -> Option<Poll<Polled>> {
        let retrying = self.retrying.as_mut()?;

        // The timer of the next retry or hedged attempt.
        if let Some(at) = retrying.attempts.poll_timeout() {
            if retrying
                .timer
                .as_ref()
                .is_none_or(|(armed, _)| *armed != at)
            {
                retrying.timer = Some((at, Box::pin(rt::sleep_until(at))));
            }
            let (_, sleep) = retrying.timer.as_mut().expect("armed");
            if sleep.as_mut().poll(cx).is_ready() {
                retrying.timer = None;
                let actions = retrying.decide(|a, ctx| a.on_timer(rt::now(), ctx));
                return Some(self.apply_polled(actions, None));
            }
        } else {
            retrying.timer = None;
        }

        // Attempts being opened.
        for i in 0..retrying.others.len() {
            let (attempt, Other::Opening(opening)) = &mut retrying.others[i] else {
                continue;
            };
            let attempt = *attempt;
            let Poll::Ready(opened) = opening.as_mut().poll(cx) else {
                continue;
            };
            match opened {
                Ok(mut stream) => {
                    let labels = stream.labels().cloned();
                    if let Some(trace) = &mut self.trace {
                        trace.attempt_peer(attempt, stream.peer().addr);
                    }
                    let addr = stream.peer().addr;
                    if retrying.primary.is_none() {
                        retrying.others.remove(i);
                        retrying.primary = Some(attempt);
                        if let Some(trace) = &mut self.trace {
                            trace.set_current(attempt);
                        }
                        self.stream = stream;
                        self.replay_on_primary(cx);
                    } else {
                        let trace = &mut self.trace;
                        let mut sent = |size| {
                            if let Some(trace) = trace.as_mut() {
                                trace.message_sent_on(attempt, size);
                            }
                        };
                        send_buffered(stream.as_mut(), &retrying.buffer, &mut sent);
                        retrying.others[i].1 = Other::Open(stream);
                    }
                    if let Some(addr) = addr {
                        self.tap(|tap| tap.on_remote_addr(addr));
                    }
                    if let Some(labels) = labels {
                        for (key, value) in labels.iter() {
                            self.tap(|tap| tap.on_optional_label(key, value));
                        }
                    }
                    return Some(Poll::Pending);
                }
                Err(status) => {
                    retrying.others.remove(i);
                    let ended = status.clone();
                    let failure = Failure {
                        status,
                        reached: Reached::Server,
                    };
                    #[cfg(compio_sim)]
                    timing_ended(&self.timing, attempt, &ended);
                    let actions =
                        retrying.decide(|a, ctx| a.on_failed(attempt, failure, rt::now(), ctx));
                    self.attempt_ended(attempt, &ended, &actions);
                    return Some(self.apply_polled(actions, None));
                }
            }
        }

        // The primary attempt's head.
        if let Some(attempt) = retrying.primary
            && let Poll::Ready(head) = self.stream.poll_head(cx, false)
        {
            return Some(self.on_attempt_head(attempt, head, None));
        }

        // The other open attempts' heads.
        let retrying = self.retrying.as_mut()?;
        for i in 0..retrying.others.len() {
            let (attempt, Other::Open(stream)) = &mut retrying.others[i] else {
                continue;
            };
            let attempt = *attempt;
            if let Poll::Ready(head) = stream.poll_head(cx, false) {
                return Some(self.on_attempt_head(attempt, head, Some(i)));
            }
        }
        None
    }

    /// Attempt `attempt` (the primary one, or `others[index]`) has a head,
    /// or failed before one.
    fn on_attempt_head(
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
    fn attempt_ended(&mut self, attempt: u32, status: &Status, actions: &[Action]) {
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
    fn apply_polled(&mut self, actions: Vec<Action>, head: Option<Head>) -> Poll<Polled> {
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
    fn apply(&mut self, actions: Vec<Action>) {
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
    fn commit(&mut self, attempt: u32) {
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
    fn replay_on_primary(&mut self, cx: &mut Context<'_>) {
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
fn trailers_only_ok(headers: &HeaderMap) -> bool {
    Status::from_header_map(headers).is_some_and(|s| s.code() == Code::Ok)
}

/// Records attempt `attempt`'s end with `status` in compio-sim's timing
/// records (`rt::sim::timing`), when one is taken. A function of the field,
/// so the call's retry state can stay borrowed.
#[cfg(compio_sim)]
fn timing_ended(
    timing: &Option<crate::rt::sim::timing::CallTiming>,
    attempt: u32,
    status: &Status,
) {
    if let Some(timing) = timing {
        timing.ended(attempt, status);
    }
}
