//! The balanced channel: a resolver, a policy and its subchannels, on one
//! core.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::{Rc, Weak};
use std::task::{Poll, Waker};

use http::Uri;

use super::{
    Backend, Controller, LbPolicy, LbState, PickInfo, Picker, Policy, SubchannelId,
    SubchannelState, Target,
};
use crate::client::connection::Connection;
use crate::client::endpoint::Endpoint;
use crate::client::resolver::Resolver;
use crate::client::stream::deadline_exceeded;
use crate::client::{ClientStream, deadline_of};
use crate::{Request, Status, rt};

/// Where the addresses come from.
enum Source {
    /// `Channel::balance_list`: these endpoints.
    List(Vec<Endpoint>),
    /// A resolver, whose addresses are dialed with the settings and
    /// authority of `template`.
    Resolver(Box<Endpoint>),
}

/// What calls see, as the policy last published it.
enum Published {
    Idle,
    Connecting,
    Ready(Rc<[Backend]>),
    Failed(Status),
}

pub(crate) struct Balancer {
    me: Weak<Balancer>,
    source: Source,
    policy_kind: Policy,
    policy: RefCell<Box<dyn LbPolicy>>,
    picker: Rc<dyn Picker>,
    subchannels: RefCell<HashMap<SubchannelId, Subchannel>>,
    last_id: Cell<SubchannelId>,
    state: RefCell<Published>,
    /// Bumped whenever `state` changes.
    changed: Signal,
    /// The policy has the latest list and is connecting: false until the
    /// first call, and again after `close`.
    active: Cell<bool>,
    /// The latest resolver result.
    latest: RefCell<Option<Result<Vec<Target>, Status>>>,
    /// The resolver's task, before and after it is started.
    resolving: RefCell<Resolving>,
    /// Bumped when the policy asks the resolver to look again.
    resolve_now: Rc<Signal>,
}

enum Resolving {
    None,
    Pending(Pin<Box<dyn Future<Output = ()>>>),
    Running(#[allow(dead_code)] rt::JoinHandle<()>),
}

struct Subchannel {
    uri: Uri,
    address: Option<std::net::SocketAddr>,
    connection: Rc<Connection>,
    /// Connects the subchannel and reports its states; dropping it stops
    /// that.
    task: Option<rt::JoinHandle<()>>,
}

impl Balancer {
    pub(crate) fn from_list(endpoints: Vec<Endpoint>, policy: Policy) -> Rc<Self> {
        let targets = (0..endpoints.len()).map(Target::Endpoint).collect();
        Self::new(
            Source::List(endpoints),
            policy,
            Some(Ok(targets)),
            |_, _| Resolving::None,
        )
    }

    pub(crate) fn from_resolver<R: Resolver>(
        template: Endpoint,
        resolver: R,
        policy: Policy,
    ) -> Rc<Self> {
        Self::new(
            Source::Resolver(Box::new(template)),
            policy,
            None,
            move |me, resolve_now| Resolving::Pending(Box::pin(resolve(me, resolver, resolve_now))),
        )
    }

    fn new(
        source: Source,
        policy_kind: Policy,
        latest: Option<Result<Vec<Target>, Status>>,
        resolving: impl FnOnce(Weak<Balancer>, Rc<Signal>) -> Resolving,
    ) -> Rc<Self> {
        let (policy, picker) = policy_kind.build();
        Rc::new_cyclic(|me| {
            let resolve_now = Rc::new(Signal::default());
            Balancer {
                me: me.clone(),
                source,
                policy_kind,
                policy: RefCell::new(policy),
                picker,
                subchannels: RefCell::new(HashMap::new()),
                last_id: Cell::new(0),
                state: RefCell::new(Published::Connecting),
                changed: Signal::default(),
                active: Cell::new(false),
                latest: RefCell::new(latest),
                resolving: RefCell::new(resolving(me.clone(), resolve_now.clone())),
                resolve_now,
            }
        })
    }

    /// The endpoint whose settings apply to every call: the template, or
    /// the first endpoint of the list.
    fn defaults(&self) -> Option<&Endpoint> {
        match &self.source {
            Source::List(endpoints) => endpoints.first(),
            Source::Resolver(template) => Some(template),
        }
    }

    /// Starts resolving and connecting, if not yet.
    fn start(&self) {
        let pending = {
            let mut resolving = self.resolving.borrow_mut();
            match std::mem::replace(&mut *resolving, Resolving::None) {
                Resolving::Pending(task) => Some(task),
                other => {
                    *resolving = other;
                    None
                }
            }
        };
        if let Some(task) = pending {
            *self.resolving.borrow_mut() = Resolving::Running(rt::spawn(task));
        }
        if self.active.replace(true) {
            return;
        }
        let latest = self.latest.borrow().clone();
        if let Some(update) = latest {
            self.with_policy(|policy, ctl| {
                let _ = policy.resolver_update(update, ctl);
            });
        }
    }

    fn with_policy(&self, f: impl FnOnce(&mut dyn LbPolicy, &mut dyn Controller)) {
        let mut policy = self.policy.borrow_mut();
        f(&mut **policy, &mut Ctl(self));
    }

    fn resolver_update(&self, update: Result<Vec<Target>, Status>) {
        *self.latest.borrow_mut() = Some(update.clone());
        if self.active.get() {
            self.with_policy(|policy, ctl| {
                if let Err(status) = policy.resolver_update(update, ctl) {
                    tracing::debug!(%status, "name resolution gave no usable addresses");
                }
            });
        }
    }

    fn subchannel_update(&self, id: SubchannelId, state: SubchannelState) {
        self.with_policy(|policy, ctl| policy.subchannel_update(id, &state, ctl));
    }

    fn publish(&self, state: Published) {
        *self.state.borrow_mut() = state;
        self.changed.notify();
    }

    /// Opens a call on a connection the picker chooses, as a plain channel
    /// does on its one connection.
    pub(crate) async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let wait_for_ready = request.wait_for_ready();
        let (metadata, _extensions, ()) = request.into_parts();
        let deadline = deadline_of(&metadata, self.defaults().and_then(|e| e.timeout_value()));
        let connection = {
            let info = PickInfo::new(path, &metadata);
            let picked = self.pick(Some(&info), wait_for_ready);
            match deadline {
                Some(deadline) => rt::timeout_at(deadline, picked)
                    .await
                    .unwrap_or_else(|_| Err(deadline_exceeded())),
                None => picked.await,
            }?
        };
        let headers = metadata.into_sanitized_headers();
        connection
            .open(path, headers, deadline, wait_for_ready, max_response_size)
            .await
    }

    /// Waits until a connection is ready, and picks one for `call`. Fails
    /// while every address fails, unless `wait_for_ready`.
    async fn pick(
        &self,
        call: Option<&PickInfo<'_>>,
        wait_for_ready: bool,
    ) -> Result<Rc<Connection>, Status> {
        loop {
            self.start();
            let seen = self.changed.generation();
            let idle = match &*self.state.borrow() {
                Published::Ready(ready) => {
                    let i = match call {
                        Some(call) => self.picker.pick(call, ready) % ready.len(),
                        None => 0,
                    };
                    return Ok(ready[i].connection.clone());
                }
                Published::Failed(status) if !wait_for_ready => return Err(status.clone()),
                Published::Idle => true,
                Published::Connecting | Published::Failed(_) => false,
            };
            if idle {
                self.with_policy(|policy, ctl| policy.exit_idle(ctl));
            }
            self.changed.changed(seen).await;
        }
    }

    /// Connects now if no connection is ready.
    pub(crate) async fn ready(&self) -> Result<(), Status> {
        self.pick(None, false).await.map(drop)
    }

    /// Whether a connection is ready.
    pub(crate) fn is_connected(&self) -> bool {
        matches!(&*self.state.borrow(), Published::Ready(_))
    }

    /// Closes every connection and starts over on the next call. The
    /// resolver keeps running.
    pub(crate) fn close(&self) {
        self.active.set(false);
        let subchannels = std::mem::take(&mut *self.subchannels.borrow_mut());
        for s in subchannels.values() {
            s.connection.close();
        }
        drop(subchannels);
        *self.policy.borrow_mut() = self.policy_kind.build().0;
        self.publish(Published::Connecting);
    }
}

impl fmt::Debug for Balancer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Balancer");
        match &self.source {
            Source::List(endpoints) => d.field(
                "endpoints",
                &endpoints.iter().map(Endpoint::uri).collect::<Vec<_>>(),
            ),
            Source::Resolver(template) => d.field("template", template.uri()),
        };
        d.field("policy", &self.policy_kind)
            .field("subchannels", &self.subchannels.borrow().len())
            .field("connected", &self.is_connected())
            .finish()
    }
}

/// What the policy does to the channel.
struct Ctl<'a>(&'a Balancer);

impl Controller for Ctl<'_> {
    fn new_subchannel(&mut self, target: &Target) -> SubchannelId {
        let b = self.0;
        let id = b.last_id.get() + 1;
        b.last_id.set(id);
        let (endpoint, address) = match (&b.source, target) {
            (Source::List(endpoints), Target::Endpoint(i)) => (endpoints[*i].clone(), None),
            (Source::Resolver(template), Target::Address(address)) => {
                (Endpoint::clone(template), Some(*address))
            }
            _ => unreachable!("targets match their source"),
        };
        let uri = endpoint.uri().clone();
        let connection = Connection::with_address(endpoint, address);
        b.subchannels.borrow_mut().insert(
            id,
            Subchannel {
                uri,
                address,
                connection,
                task: None,
            },
        );
        id
    }

    fn remove_subchannel(&mut self, id: SubchannelId) {
        // Dropping it stops its task; calls on its connection go on.
        let removed = self.0.subchannels.borrow_mut().remove(&id);
        drop(removed);
    }

    fn connect(&mut self, id: SubchannelId) {
        let b = self.0;
        let mut subchannels = b.subchannels.borrow_mut();
        if let Some(s) = subchannels.get_mut(&id) {
            let task = rt::spawn(run_subchannel(b.me.clone(), id, s.connection.clone()));
            // A task this replaces has ended, or is about to.
            s.task = Some(task);
        }
    }

    fn update_state(&mut self, state: LbState) {
        let b = self.0;
        let published = match state {
            LbState::Idle => Published::Idle,
            LbState::Connecting => Published::Connecting,
            LbState::TransientFailure(status) => Published::Failed(status),
            LbState::Ready(ids) => {
                let subchannels = b.subchannels.borrow();
                let ready: Rc<[Backend]> = ids
                    .iter()
                    .filter_map(|id| subchannels.get(id))
                    .map(|s| Backend::new(s.uri.clone(), s.address, s.connection.clone()))
                    .collect();
                if ready.is_empty() {
                    Published::Connecting
                } else {
                    Published::Ready(ready)
                }
            }
        };
        b.publish(published);
    }

    fn request_resolution(&mut self) {
        self.0.resolve_now.notify();
    }
}

/// Connects a subchannel once, and reports its states until it is idle
/// again: after its connection ends, or after the backoff of a failed dial.
async fn run_subchannel(balancer: Weak<Balancer>, id: SubchannelId, connection: Rc<Connection>) {
    let report = |state| {
        if let Some(b) = balancer.upgrade() {
            b.subchannel_update(id, state);
        }
    };
    report(SubchannelState::Connecting);
    match connection.connect().await {
        Ok(http2) => {
            report(SubchannelState::Ready);
            http2.ended().await;
        }
        Err(status) => {
            report(SubchannelState::TransientFailure(status));
            if let Some(until) = connection.backoff_until() {
                rt::sleep_until(until).await;
            }
        }
    }
    report(SubchannelState::Idle);
}

/// Runs the resolver, handing each result to the channel, and asks it to
/// look again when the policy wants.
async fn resolve<R: Resolver>(balancer: Weak<Balancer>, mut resolver: R, resolve_now: Rc<Signal>) {
    let mut seen = resolve_now.generation();
    loop {
        let result = {
            let mut next = pin!(resolver.next());
            let mut asked = pin!(resolve_now.changed(seen));
            poll_fn(|cx| {
                if let Poll::Ready(result) = next.as_mut().poll(cx) {
                    return Poll::Ready(Some(result));
                }
                asked.as_mut().poll(cx).map(|()| None)
            })
            .await
        };
        match result {
            Some(result) => {
                let Some(b) = balancer.upgrade() else { return };
                let update = result
                    .map(|addresses| addresses.into_iter().map(Target::Address).collect())
                    .map_err(|e| Status::unavailable(format!("name resolver error: {e}")));
                b.resolver_update(update);
            }
            None => {
                seen = resolve_now.generation();
                resolver.resolve_now();
            }
        }
    }
}

/// A change counter that wakes whoever waits for a change.
#[derive(Default)]
pub(crate) struct Signal {
    generation: Cell<u64>,
    waiters: RefCell<Vec<Waker>>,
}

impl Signal {
    fn generation(&self) -> u64 {
        self.generation.get()
    }

    fn notify(&self) {
        self.generation.set(self.generation.get() + 1);
        for waker in self.waiters.take() {
            waker.wake();
        }
    }

    /// Waits until the generation is past `seen`.
    async fn changed(&self, seen: u64) {
        poll_fn(|cx| {
            if self.generation.get() != seen {
                return Poll::Ready(());
            }
            let mut waiters = self.waiters.borrow_mut();
            if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
                waiters.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await
    }
}
