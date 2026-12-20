//! A channel that sends each call straight to the server core that owns its
//! route key: the driver of [`CoreMap`](super::core_map::CoreMap), and the
//! call path that reads its routes.

use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::core_map::{Action, CoreMap, Event, Route, Routes, Settings};
use super::owner::channel::{Watch, shut_down};
use super::owner::queue::Queue;
use super::{Channel, ClientStream, ConnectivityState, Endpoint, GrpcService};
use crate::metadata::MetadataMap;
use crate::routing::CoreId;
use crate::routing::service::{GET, Report, STAMP, parse_stamp};
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Code, Request, Status, rt};

/// How long a placement fetch may take.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// The largest placement report accepted.
const MAX_REPORT: usize = 4 * 1024 * 1024;

/// Computes a call's route key from its method path and request metadata.
type KeyFn = dyn Fn(&str, &MetadataMap) -> Option<u64>;

/// A channel to a server that routes calls by key (see
/// [`routing`](crate::routing)), which sends each call on a connection to
/// the core that owns its key, so the server runs it where it arrives, with
/// no hop between cores.
///
/// It learns the server's placement and each core's own port from the
/// server's placement service (`grpc_compio.v1.Placement`, served by every
/// server with [`route_by`](crate::server::Server::route_by)), through a
/// connection to `endpoint`. For each call, `key` gets the method path and
/// request metadata and returns its route key, the same one the server's
/// `route_by` computes; the channel works out the owner core and sends the
/// call to that core's port (see
/// [`ListenerOptions::core_port`](crate::server::ListenerOptions::core_port)).
///
/// Calls with no key, calls made before the placement is known, calls to a
/// core without its own port and calls under a custom placement (which only
/// the server can compute) go to `endpoint`, and the server redirects them.
/// So does a call whose core port fails to connect: that port is skipped
/// for a while, with backoff, and the placement is fetched again. If the
/// server's placement changes (a bucket moves, or it restarts with another
/// number of cores or other core ports), the calls it has to redirect come
/// back stamped with its placement, and the channel fetches it again.
///
/// Each core port gets one connection, or a group of them with
/// [`connections_per_core`](Self::connections_per_core).
///
/// Like [`Channel`], it is cheap to clone and `!Send`: make one per client
/// core.
///
/// ```no_run
/// use grpc_compio::client::{CoreAwareChannel, Endpoint};
///
/// let channel = CoreAwareChannel::new(
///     Endpoint::from_static("http://10.0.0.1:50051"),
///     |_path, metadata| metadata.get("shard-id")?.to_str().ok()?.parse().ok(),
/// );
/// // Use it as any channel: `MyClient::new(channel.clone())`.
/// ```
#[derive(Clone)]
pub struct CoreAwareChannel {
    shared: Rc<Shared>,
    /// The layers every call goes through, outermost first.
    layers: ClientLayers,
}

struct Shared {
    base: Channel,
    key: Box<KeyFn>,
    published: Rc<Watch<Published>>,
    events: Rc<Queue<Event>>,
    started: std::cell::Cell<bool>,
    /// Connections to each core port, at most.
    per_core: std::cell::Cell<usize>,
    /// `shutdown` ran.
    shut: std::cell::Cell<bool>,
    /// The driver: started by the first call, stopped with the last clone.
    driver: RefCell<Option<rt::JoinHandle<()>>>,
    endpoint: Endpoint,
}

/// What calls route by: the routes and a channel to each core port in
/// them; and how the last fetch went.
#[derive(Default, Clone)]
struct Published {
    routes: Routes,
    channels: Vec<Option<(u16, Channel)>>,
    /// A fetch has worked.
    fetched: bool,
    /// The last fetch failed, with this.
    error: Option<Status>,
}

impl fmt::Debug for CoreAwareChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (published, _) = self.shared.published.current();
        f.debug_struct("CoreAwareChannel")
            .field("uri", self.shared.endpoint.uri())
            .field("placement", &published.routes.spec)
            .field("ports", &published.routes.ports)
            .finish()
    }
}

impl CoreAwareChannel {
    /// A channel to the server at `endpoint` that routes calls by the key
    /// `key` computes. Nothing is fetched or dialed until the first call.
    pub fn new(
        endpoint: Endpoint,
        key: impl Fn(&str, &MetadataMap) -> Option<u64> + 'static,
    ) -> Self {
        CoreAwareChannel {
            shared: Rc::new(Shared {
                base: endpoint.connect_lazy(),
                key: Box::new(key),
                published: Rc::new(Watch::new(Published::default())),
                events: Rc::default(),
                started: std::cell::Cell::new(false),
                per_core: std::cell::Cell::new(1),
                shut: std::cell::Cell::new(false),
                driver: RefCell::new(None),
                endpoint,
            }),
            layers: ClientLayers::default(),
        }
    }

    /// Keeps up to `n` connections to each core port (default 1; at most
    /// [`Endpoint::MAX_CONNECTIONS_PER_ADDRESS`], and 0 counts as 1), so one core's
    /// calls aren't held to one HTTP/2 connection's stream limit, flow
    /// control and TCP stream.
    ///
    /// A call to a core goes on its connection with the fewest open
    /// streams (ties in turn). Another connection opens only when every
    /// open one is busy, with 3/4 of the server's
    /// `SETTINGS_MAX_CONCURRENT_STREAMS` open (of 100 when it sets none),
    /// and an extra one closes after 30 s with no stream open. Every
    /// connection to a core port lands on that core. Set it before the
    /// first call.
    pub fn connections_per_core(self, n: usize) -> Self {
        self.shared
            .per_core
            .set(n.clamp(1, Endpoint::MAX_CONNECTIONS_PER_ADDRESS));
        self
    }

    /// Fetches the placement now if it isn't known yet, and waits until it
    /// is (or the fetch failed, after which calls go to the shared port
    /// until a retry works).
    pub async fn ready(&self) -> Result<(), Status> {
        if self.shared.shut.get() {
            return Err(shut_down());
        }
        self.shared.start();
        loop {
            let (published, version) = self.shared.published.current();
            if published.fetched {
                return Ok(());
            }
            if let Some(error) = &published.error {
                return Err(error.clone());
            }
            self.shared.published.changed(version).await;
        }
    }

    /// The connectivity state of the connection to `endpoint`, the shared
    /// port every call can fall back to, as [`Channel::state`]; with
    /// `try_to_connect`, it connects (and fetches the placement) if idle.
    pub fn state(&self, try_to_connect: bool) -> ConnectivityState {
        if try_to_connect {
            self.shared.start();
        }
        self.shared.base.state(try_to_connect)
    }

    /// Waits until [`state`](Self::state) is no longer `from`, as
    /// [`Channel::wait_for_state_change`].
    pub async fn wait_for_state_change(&self, from: ConnectivityState) -> ConnectivityState {
        self.shared.base.wait_for_state_change(from).await
    }

    /// The core a call with route key `key` goes to now, if the channel
    /// sends it to that core's own port; `None` when it goes to the shared
    /// port.
    pub fn core_of(&self, key: u64) -> Option<CoreId> {
        match self.shared.published.current().0.routes.route(key) {
            Route::Core(core, _) => Some(core),
            Route::Shared => None,
        }
    }

    /// Shuts the channel (and its clones) down for good, as
    /// [`Channel::shutdown`]: the connection to `endpoint` and to each core
    /// port alike. The placement is no longer fetched, and calls in flight
    /// and every later call end with `Cancelled`.
    pub fn shutdown(&self) {
        let shared = &self.shared;
        if shared.shut.replace(true) {
            return;
        }
        drop(shared.driver.take());
        shared.base.shutdown();
        let (published, _) = shared.published.current();
        for (_, channel) in published.channels.iter().flatten() {
            channel.shutdown();
        }
    }
}

impl Shared {
    /// The endpoint of the channels to core ports: a connection group each.
    fn core_endpoint(&self) -> Endpoint {
        self.endpoint
            .clone()
            .max_connections_per_address(self.per_core.get())
            .connection_group(true)
    }

    /// Starts the driver, if not yet.
    fn start(&self) {
        if self.shut.get() || self.started.replace(true) {
            return;
        }
        self.events.push(Event::Start);
        let driver = run(
            self.base.clone(),
            self.core_endpoint(),
            self.published.clone(),
            self.events.clone(),
        );
        *self.driver.borrow_mut() = Some(rt::spawn(driver));
    }

    /// Hooks the end of `stream`: a placement stamp on it means the server
    /// had to redirect the call. `direct`: the call went straight to the
    /// port of the core the channel thought owned its key.
    fn watch(&self, stream: &ClientStream, direct: bool) {
        let events = self.events.clone();
        stream.on_end(move |status| {
            if let Some(stamp) = status.metadata().get(STAMP)
                && let Some((cores, version)) = parse_stamp(stamp.as_encoded_bytes())
            {
                events.push(Event::Stamped {
                    cores,
                    version,
                    direct,
                });
            }
        });
    }
}

impl CoreAwareChannel {
    /// This channel, with every call going through `layer`, after the
    /// layers added before it: the first added is the outermost. Layers run
    /// on the calling core, before the call picks a server core. See
    /// [`ClientLayer`](crate::service::ClientLayer) and [`Channel::layer`].
    pub fn layer(mut self, layer: impl crate::service::ClientLayer) -> Self {
        self.layers.push(layer);
        self
    }

    /// Opens a call past the layers.
    async fn open(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let shared = &self.shared;
        if shared.shut.get() {
            return Err(shut_down());
        }
        shared.start();
        let target = (shared.key)(path, request.metadata()).and_then(|key| {
            let (published, _) = shared.published.current();
            match published.routes.route(key) {
                Route::Core(core, port) => {
                    let channel = published.channels.get(core.index())?.as_ref()?;
                    Some((core, port, channel.1.clone()))
                }
                Route::Shared => None,
            }
        });
        let mut direct = false;
        let stream = match target {
            Some((core, port, channel)) => {
                let (metadata, extensions, ()) = request.into_parts();
                let again = Request::from_parts(metadata.clone(), extensions.clone(), ());
                let mut first = Request::from_parts(metadata, extensions, ());
                // Never wait on a core port: one that is down fails the
                // call at once, and the shared port takes it, waiting for
                // ready there if the call asked to.
                first.set_wait_for_ready(false);
                match channel.call(path, first, max_response_size).await {
                    // The core's port can't be reached: skip it for now,
                    // and send this call to the shared port.
                    Err(status)
                        if status.code() == Code::Unavailable && !channel.is_connected() =>
                    {
                        tracing::debug!(%core, port, %status, "core port unavailable");
                        shared.events.push(Event::CoreFailed { core, port });
                        shared.base.call(path, again, max_response_size).await?
                    }
                    result => {
                        direct = true;
                        result?
                    }
                }
            }
            None => shared.base.call(path, request, max_response_size).await?,
        };
        shared.watch(&stream, direct);
        Ok(stream)
    }
}

impl CallTarget for CoreAwareChannel {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(CoreAwareChannel::open(
            self,
            path,
            request,
            max_response_size,
        ))
    }
}

impl GrpcService for CoreAwareChannel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        match self.layers.get() {
            None => self.open(path, request, max_response_size).await,
            Some(layers) => {
                ClientNext::new(layers, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }
    }
}

/// Fetches the server's placement through `channel`.
async fn fetch(channel: &Channel) -> Result<Report, Status> {
    let mut request = Request::new(());
    request.set_timeout(FETCH_TIMEOUT);
    let stream = channel.call(GET, request, MAX_REPORT).await?;
    stream.send_message(Bytes::new()).await?;
    stream.close_send();
    let message = stream.single_message().await?;
    Report::decode(message).map_err(|e| Status::internal(format!("bad placement report: {e}")))
}

/// A placement fetch in flight.
type Fetching = Pin<Box<dyn Future<Output = Result<Report, Status>>>>;

/// The driver of a core-aware channel's [`CoreMap`]. Runs until the
/// channel is dropped.
async fn run(
    base: Channel,
    endpoint: Endpoint,
    published: Rc<Watch<Published>>,
    events: Rc<Queue<Event>>,
) {
    // From the runtime's generator, which the simulator seeds: a seed made
    // from a heap address differs run to run, so a failing seed would not
    // replay.
    let seed = rt::random_u64();
    let mut map = CoreMap::new(Settings::default(), seed);
    let mut fetching: Option<Fetching> = None;
    let mut timer = pin!(timer_at(None));
    let mut armed: Option<Instant> = None;
    let mut taken = Vec::new();
    let mut actions = Vec::new();
    poll_fn(|cx| {
        loop {
            let now = rt::now();
            let mut progressed = false;
            if events.poll_drain(cx, &mut taken).is_ready() {
                progressed = true;
                for event in taken.drain(..) {
                    map.handle(event, now, &mut actions);
                }
            }
            if let Some(fetch) = fetching.as_mut()
                && let Poll::Ready(result) = fetch.as_mut().poll(cx)
            {
                fetching = None;
                progressed = true;
                let event = match result {
                    Ok(report) => Event::Fetched(report),
                    Err(status) => {
                        tracing::debug!(%status, "placement fetch failed");
                        let (current, _) = published.current();
                        published.publish(Published {
                            error: Some(status),
                            ..Published::clone(&current)
                        });
                        Event::FetchFailed
                    }
                };
                map.handle(event, now, &mut actions);
            }
            if let Some(sleeping) = timer.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                timer.set(None);
                armed = None;
                progressed = true;
                map.handle(Event::Timer, now, &mut actions);
            }
            for action in actions.drain(..) {
                progressed = true;
                match action {
                    Action::Fetch => {
                        let base = base.clone();
                        fetching = Some(Box::pin(async move { fetch(&base).await }));
                    }
                    Action::Publish => {
                        let (current, _) = published.current();
                        published.publish(publish(map.routes(now), &current, &endpoint));
                    }
                }
            }
            let deadline = map.poll_timeout();
            if deadline != armed {
                timer.set(timer_at(deadline));
                armed = deadline;
                progressed = true;
            }
            if !progressed {
                return Poll::<()>::Pending;
            }
        }
    })
    .await;
}

/// The routes to publish, with a channel per core port: the one already
/// open to that port, or a new one.
fn publish(routes: Routes, current: &Published, endpoint: &Endpoint) -> Published {
    let channels = routes
        .ports
        .iter()
        .enumerate()
        .map(|(core, port)| {
            let port = (*port)?;
            if let Some(Some((open, channel))) = current.channels.get(core)
                && *open == port
            {
                return Some((port, channel.clone()));
            }
            Some((port, endpoint.with_port(port)?.connect_lazy()))
        })
        .collect();
    Published {
        routes,
        channels,
        fetched: true,
        error: None,
    }
}

fn timer_at(deadline: Option<Instant>) -> Option<impl Future<Output = ()>> {
    deadline.map(rt::sleep_until)
}
