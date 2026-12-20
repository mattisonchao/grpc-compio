use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::client::Channel;
use grpc_compio::rt;

use super::state::{Action, LrsState};
use crate::client::XdsClient;
use crate::lb::LoadStore;
use crate::pb::envoy::service::load_stats::v3::load_reporting_service_client::LoadReportingServiceClient;
use crate::pb::envoy::service::load_stats::v3::{LoadStatsRequest, LoadStatsResponse};

/// Reports load to the management server while it lives.
pub struct LrsClient {
    _driver: rt::JoinHandle<()>,
}

impl std::fmt::Debug for LrsClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LrsClient").finish_non_exhaustive()
    }
}

impl LrsClient {
    /// Starts reporting the load in `loads` to `client`'s first management
    /// server.
    pub fn start(client: &XdsClient, loads: Rc<LoadStore>) -> Self {
        Self::start_with_backoff(client, loads, Duration::from_secs(1))
    }

    pub(crate) fn start_with_backoff(
        client: &XdsClient,
        loads: Rc<LoadStore>,
        initial_backoff: Duration,
    ) -> Self {
        let server = &client.bootstrap().servers[0];
        let state = LrsState::new(client.node_pb().clone(), initial_backoff, rt::now());
        let driver = match crate::client::channel_for(server, client.child_channel_config()) {
            Ok(channel) => rt::spawn(run(state, channel, loads)),
            // The ADS calls to the same server fail with the same error.
            Err(error) => {
                tracing::warn!(%error, "not reporting load");
                rt::spawn(async {})
            }
        };
        LrsClient { _driver: driver }
    }
}

enum Event {
    Response(u64, LoadStatsResponse),
    Closed(u64),
}

struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    waker: RefCell<Option<Waker>>,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Queue {
            items: RefCell::new(VecDeque::new()),
            waker: RefCell::new(None),
        }
    }
}

impl<T> Queue<T> {
    fn push(&self, t: T) {
        self.items.borrow_mut().push_back(t);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    fn poll_pop(&self, cx: &mut Context<'_>) -> Poll<T> {
        match self.items.borrow_mut().pop_front() {
            Some(t) => Poll::Ready(t),
            None => {
                *self.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

struct Requests(Rc<Queue<LoadStatsRequest>>);

impl Stream for Requests {
    type Item = LoadStatsRequest;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<LoadStatsRequest>> {
        self.0.poll_pop(cx).map(Some)
    }
}

/// The driver: the only code that touches the state machine.
async fn run(mut state: LrsState, channel: Channel, loads: Rc<LoadStore>) {
    let events = Rc::new(Queue::<Event>::default());
    let mut requests: Option<Rc<Queue<LoadStatsRequest>>> = None;
    let mut _stream: Option<rt::JoinHandle<()>> = None;
    loop {
        for action in state.take_actions() {
            match action {
                Action::StartStream { generation } => {
                    let q = Rc::new(Queue::default());
                    requests = Some(q.clone());
                    _stream = Some(rt::spawn(run_stream(
                        channel.clone(),
                        generation,
                        q,
                        events.clone(),
                    )));
                }
                Action::Send(r) => {
                    if let Some(q) = &requests {
                        q.push(*r);
                    } // coverage: unreachable (the StartStream that sets the queue comes before any Send)
                }
                Action::ResetLoads => {
                    loads.take();
                }
            }
        }
        let next = poll_fn(|cx| events.poll_pop(cx));
        let event = match state.poll_timeout() {
            Some(at) => rt::timeout_at(at, next).await.ok(),
            None => Some(next.await),
        };
        let now = rt::now();
        match event {
            Some(Event::Response(g, r)) => state.on_response(g, r, now),
            Some(Event::Closed(g)) => state.on_stream_closed(g, now, rt::random_u64()),
            None => {}
        }
        state.on_timer(now, &mut || loads.take());
    }
}

async fn run_stream(
    channel: Channel,
    generation: u64,
    requests: Rc<Queue<LoadStatsRequest>>,
    events: Rc<Queue<Event>>,
) {
    let client = LoadReportingServiceClient::new(channel);
    if let Ok(resp) = client.stream_load_stats(Requests(requests)).await {
        let mut responses = resp.into_inner();
        while let Ok(Some(r)) = responses.message().await {
            events.push(Event::Response(generation, r));
        }
    }
    events.push(Event::Closed(generation));
}
