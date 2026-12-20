use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_core::Stream;
use grpc_compio::client::Channel;
use grpc_compio::rt;

use super::WatchSlot;
use super::metrics::DriverMetrics;
use super::state::ResourceDump;
use super::state::{Action, AdsState, WatcherId};
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_client::AggregatedDiscoveryServiceClient;
use crate::pb::envoy::service::discovery::v3::{DiscoveryRequest, DiscoveryResponse};
use crate::resource::ResourceType;

/// What the driver is told.
pub(super) enum Command {
    Watch {
        ty: ResourceType,
        name: String,
        id: WatcherId,
    },
    Unwatch {
        id: WatcherId,
    },
    /// The stream reached the server: the call is on a connection and
    /// started sending.
    Connected {
        generation: u64,
    },
    Response {
        generation: u64,
        response: DiscoveryResponse,
    },
    Closed {
        generation: u64,
        reason: String,
    },
    Dump(Rc<DumpReply>),
}

/// Where the driver puts a dump.
#[derive(Default)]
pub(super) struct DumpReply {
    pub(super) value: RefCell<Option<Vec<ResourceDump>>>,
    pub(super) waker: RefCell<Option<Waker>>,
}

/// The driver's command queue and the watchers it delivers to.
#[derive(Default)]
pub(super) struct Shared {
    commands: RefCell<VecDeque<Command>>,
    waker: RefCell<Option<Waker>>,
    pub(super) watchers: RefCell<HashMap<WatcherId, Rc<WatchSlot>>>,
}

impl Shared {
    pub(super) fn command(&self, c: Command) {
        self.commands.borrow_mut().push_back(c);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    /// Waits until a command is queued.
    async fn wait_for_command(&self) {
        poll_fn(|cx| {
            if self.commands.borrow().is_empty() {
                *self.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

/// The request side of one ADS stream: the driver pushes, the call sends.
#[derive(Default)]
struct RequestQueue {
    queue: RefCell<VecDeque<DiscoveryRequest>>,
    waker: RefCell<Option<Waker>>,
}

impl RequestQueue {
    fn push(&self, r: DiscoveryRequest) {
        self.queue.borrow_mut().push_back(r);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

struct RequestStream {
    queue: Rc<RequestQueue>,
    /// Told once, on the first poll, that the stream reached the server.
    connected: Option<(Rc<Shared>, u64)>,
}

impl Stream for RequestStream {
    type Item = DiscoveryRequest;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<DiscoveryRequest>> {
        let this = self.get_mut();
        // The call polls its messages only once it has a stream on a
        // connection whose server has spoken: the point from which gRFC
        // A57 runs the does-not-exist timers.
        if let Some((shared, generation)) = this.connected.take() {
            shared.command(Command::Connected { generation });
        }
        match this.queue.queue.borrow_mut().pop_front() {
            Some(r) => Poll::Ready(Some(r)),
            None => {
                *this.queue.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// The driver: the only code that touches the state machine.
pub(super) async fn run_driver(
    shared: Rc<Shared>,
    mut state: AdsState,
    channels: Vec<Channel>,
    mut metrics: DriverMetrics,
) {
    // Per server: the request queue and task of its current stream.
    let mut streams: Vec<Option<(Rc<RequestQueue>, rt::JoinHandle<()>)>> =
        channels.iter().map(|_| None).collect();
    loop {
        let now = rt::now();
        let commands: Vec<Command> = shared.commands.borrow_mut().drain(..).collect();
        for c in commands {
            match c {
                Command::Watch { ty, name, id } => state.watch(ty, &name, id, now),
                Command::Unwatch { id } => state.unwatch(id, now),
                Command::Connected { generation } => state.on_stream_connected(generation, now),
                Command::Response {
                    generation,
                    response,
                } => state.on_response(generation, response, now),
                Command::Closed { generation, reason } => {
                    tracing::debug!(%reason, "xDS stream closed");
                    state.on_stream_closed(generation, &reason, now, rt::random_u64())
                }
                Command::Dump(reply) => {
                    *reply.value.borrow_mut() = Some(state.dump());
                    if let Some(w) = reply.waker.borrow_mut().take() {
                        w.wake();
                    } // coverage: unreachable (the dump caller has polled, so parked its waker, before the driver runs the dump)
                }
            }
        }
        state.on_timer(now);
        for action in state.take_actions() {
            match action {
                Action::StartStream { server, generation } => {
                    let q = Rc::new(RequestQueue::default());
                    // Replacing the handle cancels the previous stream.
                    let task = rt::spawn(run_stream(
                        shared.clone(),
                        channels[server].clone(),
                        generation,
                        q.clone(),
                    ));
                    streams[server] = Some((q, task));
                }
                Action::CloseStream { server } => {
                    streams[server] = None;
                }
                Action::Send { server, request } => {
                    if let Some((q, _)) = &streams[server] {
                        q.push(*request);
                    } // coverage: unreachable (a Send always follows the StartStream of its server)
                }
                Action::Notify { watcher, event } => {
                    let slot = shared.watchers.borrow().get(&watcher).cloned();
                    if let Some(slot) = slot {
                        slot.push(event);
                    }
                }
                Action::Connected { server, connected } => metrics.connected(server, connected),
                Action::ResourceUpdates {
                    server,
                    ty,
                    valid,
                    invalid,
                } => metrics.resource_updates(server, ty, valid, invalid),
            }
        }
        metrics.resources(&state);
        match state.poll_timeout() {
            Some(deadline) => {
                let _ = rt::timeout_at(deadline, shared.wait_for_command()).await;
            }
            None => shared.wait_for_command().await,
        }
    }
}

/// One ADS call: forwards responses and the end of the call to the driver.
async fn run_stream(
    shared: Rc<Shared>,
    channel: Channel,
    generation: u64,
    requests: Rc<RequestQueue>,
) {
    let client = AggregatedDiscoveryServiceClient::new(channel);
    let reason = match client
        .stream_aggregated_resources(RequestStream {
            queue: requests,
            connected: Some((shared.clone(), generation)),
        })
        .await
    {
        Err(status) => status.to_string(),
        Ok(response) => {
            let mut responses = response.into_inner();
            loop {
                match responses.message().await {
                    Ok(Some(response)) => shared.command(Command::Response {
                        generation,
                        response,
                    }),
                    Ok(None) => break "the server ended the stream".to_owned(),
                    Err(status) => break status.to_string(),
                }
            }
        }
    };
    shared.command(Command::Closed { generation, reason });
}
