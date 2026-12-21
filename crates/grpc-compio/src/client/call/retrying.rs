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
}

mod outcome;

#[cfg(compio_sim)]
use self::outcome::timing_ended;
