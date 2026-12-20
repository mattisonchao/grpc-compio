//! The balancer call: one `BalanceLoad` stream at a time on the balancer
//! channel, started again with backoff when it ends, with client load
//! reports at the interval the balancer asks for. It runs on tasks of its
//! own and hands what the balancer says to the policy.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};

use futures_core::Stream;
use grpc_compio::client::Channel;
use grpc_compio::client::lb::PolicyWaker;
use grpc_compio::{Request, rt};

use crate::pb::load_balance_request::LoadBalanceRequestType;
use crate::pb::load_balance_response::LoadBalanceResponseType;
use crate::pb::load_balancer_client::LoadBalancerClient;
use crate::pb::{ClientStats, InitialLoadBalanceRequest, LoadBalanceRequest, Server};
use crate::stats::{Stats, is_zero};

/// The backoff between balancer calls, as gRPC C++'s
/// (`GRPC_GRPCLB_RECONNECT_*`): 1 s, times 1.6 per attempt, up to 120 s,
/// 20% jitter.
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const BACKOFF_MULTIPLIER: f64 = 1.6;
const MAX_BACKOFF: Duration = Duration::from_secs(120);
const JITTER: f64 = 0.2;

/// What the balancer said, for the policy.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Event {
    /// A server list.
    ServerList(Vec<Server>),
    /// Use the resolver's backends until the next server list.
    Fallback,
    /// The call ended (or never started), and the next one starts after a
    /// backoff.
    Ended,
}

/// Where the balancer tasks leave events, and the waker that runs the
/// policy to take them.
pub(crate) struct Inbox {
    events: RefCell<Vec<(u64, Event)>>,
    waker: PolicyWaker,
}

impl Inbox {
    pub(crate) fn new(waker: PolicyWaker) -> Self {
        Inbox {
            events: RefCell::default(),
            waker,
        }
    }

    pub(crate) fn push(&self, generation: u64, event: Event) {
        self.events.borrow_mut().push((generation, event));
        self.waker.wake();
    }

    /// The events since the last call, with the generation of the balancer
    /// channel that sent each.
    pub(crate) fn take(&self) -> Vec<(u64, Event)> {
        std::mem::take(&mut *self.events.borrow_mut())
    }

    /// Whether there are events to take.
    pub(crate) fn pending(&self) -> bool {
        !self.events.borrow().is_empty()
    }
}

/// What a balancer call needs.
pub(crate) struct Call {
    pub(crate) channel: Channel,
    pub(crate) service_name: String,
    pub(crate) timeout: Option<Duration>,
    pub(crate) stats: Rc<Stats>,
    pub(crate) inbox: Rc<Inbox>,
    pub(crate) generation: u64,
}

/// Runs balancer calls until dropped: each that ends is followed by the
/// next, at once if the balancer had answered, else after a backoff.
pub(crate) async fn run(call: Call) {
    let mut backoff = INITIAL_BACKOFF;
    loop {
        let answered = once(&call).await;
        call.inbox.push(call.generation, Event::Ended);
        if answered {
            backoff = INITIAL_BACKOFF;
            continue;
        }
        rt::sleep(jittered(backoff)).await;
        backoff = backoff.mul_f64(BACKOFF_MULTIPLIER).min(MAX_BACKOFF);
    }
}

/// `backoff`, give or take [`JITTER`].
fn jittered(backoff: Duration) -> Duration {
    let unit = (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64;
    backoff.mul_f64(1.0 + JITTER * (2.0 * unit - 1.0))
}

/// One balancer call. Returns whether the balancer answered at all.
async fn once(call: &Call) -> bool {
    let client = LoadBalancerClient::new(call.channel.clone());
    let queue = Rc::new(Queue::default());
    queue.push(LoadBalanceRequest {
        load_balance_request_type: Some(LoadBalanceRequestType::InitialRequest(
            InitialLoadBalanceRequest {
                name: call.service_name.clone(),
            },
        )),
    });
    let mut request = Request::new(Requests(queue.clone()));
    if let Some(timeout) = call.timeout {
        request.set_timeout(timeout);
    }
    let Ok(response) = client.balance_load(request).await else {
        return false;
    };
    let mut responses = response.into_inner();
    let mut answered = false;
    // Dropping it stops the reports.
    let mut _reporter = None;
    while let Ok(Some(response)) = responses.message().await {
        answered = true;
        match response.load_balance_response_type {
            Some(LoadBalanceResponseType::InitialResponse(initial)) => {
                let interval = initial
                    .client_stats_report_interval
                    .and_then(|d| Duration::try_from(d).ok())
                    .filter(|d| !d.is_zero());
                if let Some(interval) = interval {
                    // Counts from before this call aren't its to report.
                    let _ = call.stats.take();
                    let (stats, queue) = (call.stats.clone(), queue.clone());
                    _reporter = Some(rt::spawn(report(stats, queue, interval)));
                }
            }
            Some(LoadBalanceResponseType::ServerList(list)) => {
                call.inbox
                    .push(call.generation, Event::ServerList(list.servers));
            }
            Some(LoadBalanceResponseType::FallbackResponse(_)) => {
                call.inbox.push(call.generation, Event::Fallback);
            }
            // A response of a kind this version doesn't know.
            None => {}
        }
    }
    answered
}

/// Sends a client load report every `interval`, skipping a report that
/// counts nothing when the last one counted nothing too, as gRPC C++ does.
async fn report(stats: Rc<Stats>, queue: Rc<Queue>, interval: Duration) {
    let mut last_was_zero = false;
    loop {
        rt::sleep(interval).await;
        let report = stats.take();
        let zero = is_zero(&report);
        if zero && last_was_zero {
            continue;
        }
        last_was_zero = zero;
        let since_epoch = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default();
        queue.push(LoadBalanceRequest {
            load_balance_request_type: Some(LoadBalanceRequestType::ClientStats(ClientStats {
                timestamp: Some(prost_types::Timestamp {
                    seconds: i64::try_from(since_epoch.as_secs()).unwrap_or(i64::MAX),
                    nanos: i32::try_from(since_epoch.subsec_nanos()).unwrap_or(0),
                }),
                ..report
            })),
        });
    }
}

/// The requests of a balancer call, waiting to go out.
#[derive(Default)]
struct Queue {
    requests: RefCell<VecDeque<LoadBalanceRequest>>,
    waker: Cell<Option<Waker>>,
}

impl Queue {
    fn push(&self, request: LoadBalanceRequest) {
        self.requests.borrow_mut().push_back(request);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

/// The request stream of a balancer call: it never ends by itself.
struct Requests(Rc<Queue>);

impl Stream for Requests {
    type Item = LoadBalanceRequest;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<LoadBalanceRequest>> {
        match self.0.requests.borrow_mut().pop_front() {
            Some(request) => Poll::Ready(Some(request)),
            None => {
                self.0.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_stays_within_a_fifth() {
        rt::test(|| async {
            for _ in 0..100 {
                let d = jittered(Duration::from_secs(10));
                assert!(
                    d >= Duration::from_secs(8) && d <= Duration::from_secs(12),
                    "{d:?}"
                );
            }
        });
    }

    #[test]
    fn the_inbox_wakes_the_policy() {
        let inbox = Inbox::new(PolicyWaker::detached());
        assert!(!inbox.pending());
        inbox.push(3, Event::Fallback);
        assert!(inbox.pending());
        assert_eq!(inbox.take(), [(3, Event::Fallback)]);
        assert!(!inbox.pending());
    }
}
