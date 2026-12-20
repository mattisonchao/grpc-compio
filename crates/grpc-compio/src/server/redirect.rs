//! Server-side core routing: a call runs on the core that owns its key, and
//! its response names that core (`compio-owner-core`).
//!
//! On the core that accepts a call, the server's [`Router`] finds the key
//! and the [`Placement`] its owner: from this core's own copy
//! ([`Placement::lookup`]), or, when that misses, by awaiting
//! [`Placement::resolve`]. A call for another core is handed to it, unread:
//! its head and stream go through the owner's inbox, while the connection
//! stays on the accepting core, which passes the call's frames on. The owner
//! runs the call through its own services, as if it had accepted it: its
//! handler, deadline, observer and flow control are the same as for a call
//! that arrived there.
//!
//! The owner looks the key up again when the call arrives. If it no longer
//! owns the key (it moved, or a view was stale), it sends the call back,
//! still unread, to the accepting core, which looks the owner up again; a
//! call handed to an owner more than [`MAX_HANDOFFS`] times fails
//! `Unavailable`.
//!
//! The response of every call whose route named an owner core carries that
//! core in its first header block ([`Hinted`]), so clients learn where the
//! key lives, unless the call came on a connection steered to that core.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::codec::Chunk;
use crate::metadata::MetadataMap;
use crate::routing::{
    Core, CoreClaim, CoreGroup, CoreId, Lookup, OWNER_CORE, Placement, Route, RouteKey, Router,
};
use crate::server::stream::{ServerStream, StreamGone};
use crate::server::trailers_only;
use crate::transport::Error;
use crate::{Status, rt};

/// How many times one call may be handed to an owner before it fails with
/// `Unavailable`: the first hand-off, and three more after bounces.
const MAX_HANDOFFS: u32 = 4;

/// The server's router, boxed.
type RouteFn = dyn Fn(&str, &MetadataMap) -> Route;

/// The placement's answer after a miss.
type Answer = Pin<Box<dyn Future<Output = Option<CoreId>>>>;

/// A [`Placement`], boxed.
trait DynPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup;
    fn resolve(&self, key: RouteKey) -> Answer;
}

impl<P: Placement> DynPlacement for P {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Placement::lookup(self, key)
    }

    fn resolve(&self, key: RouteKey) -> Answer {
        Placement::resolve(self, key)
    }
}

/// A server's core routing: the core it serves as, and how it finds each
/// call's owner. Without [`set_route`](Self::set_route) every call runs
/// where it arrives.
#[derive(Clone, Default)]
pub(crate) struct CoreRouting {
    core: Option<Core>,
    route: Option<Rc<RouteBy>>,
}

struct RouteBy {
    router: Box<RouteFn>,
    placement: Box<dyn DynPlacement>,
}

impl fmt::Debug for CoreRouting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreRouting")
            .field("core", &self.core.as_ref().map(Core::id))
            .field("cores", &self.core.as_ref().map(Core::count))
            .field("route_by", &self.route.is_some())
            .finish()
    }
}

/// The other core a call goes to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Owner {
    key: RouteKey,
    core: CoreId,
    /// The core the call's connection is steered to, if any.
    steered: Option<CoreId>,
}

/// Where a new call goes, as far as is known without waiting.
pub(crate) enum Routed {
    /// It runs here or goes to its owner.
    Placed(Placed),
    /// The router refused it with this status.
    Reject(Status),
    /// The placement must be asked first.
    Resolve(Resolve),
}

/// Where a call goes.
pub(crate) enum Placed {
    /// It runs here; its response names `hint` as the owner core.
    Run { hint: Option<CoreId> },
    /// It goes to its owner core.
    Move(Owner),
}

/// A call waiting for its placement to resolve its key.
pub(crate) struct Resolve {
    key: RouteKey,
    steered: Option<CoreId>,
    answer: Answer,
}

impl Resolve {
    /// The placement's answer; `None` once `deadline` passes first.
    async fn answer(self, deadline: Option<Instant>) -> (RouteKey, Option<CoreId>, Option<CoreId>) {
        let Resolve {
            key,
            steered,
            answer,
        } = self;
        let owner = match deadline {
            Some(at) => rt::timeout_at(at, answer).await.ok().flatten(),
            None => answer.await,
        };
        (key, steered, owner)
    }
}

/// What becomes of a call handed to this core.
pub(crate) enum Arrival {
    /// It runs here; its response names `hint` as the owner core.
    Run(Moving, Option<CoreId>),
    /// It went on to another core, or was answered.
    Gone,
    /// The placement must be asked first.
    Resolve(Parcel, Resolve),
}

/// The owner core to name in a call's response: none when the call came on
/// a connection steered to that core already.
fn hint(owner: CoreId, steered: Option<CoreId>) -> Option<CoreId> {
    (steered != Some(owner)).then_some(owner)
}

impl CoreRouting {
    pub(crate) fn set_core(&mut self, core: &Core) {
        self.core = Some(core.clone());
    }

    /// The core this server serves as, if it was given one. Read by HTTP/3.
    #[cfg_attr(not(all(feature = "server", feature = "http3")), allow(dead_code))]
    pub(crate) fn core_id(&self) -> Option<CoreId> {
        self.core.as_ref().map(Core::id)
    }

    pub(crate) fn set_route(&mut self, placement: impl Placement, router: impl Router) {
        self.route = Some(Rc::new(RouteBy {
            router: Box::new(move |path: &str, metadata: &MetadataMap| {
                router.route(path, metadata)
            }),
            placement: Box::new(placement),
        }));
    }

    /// The core this server serves as, when it steers connections with
    /// `CONNECT core-K`: only with [`set_route`](Self::set_route), so a
    /// server with the default router never parses CONNECT.
    pub(crate) fn steering(&self) -> Option<&Core> {
        self.route.as_ref().and(self.core.as_ref())
    }

    /// Checks the settings before serving.
    ///
    /// # Panics
    ///
    /// If the server routes calls but serves as no core.
    pub(crate) fn check(&self) {
        assert!(
            self.route.is_none() || self.core.is_some(),
            "Server::route_by needs Server::core: give the server the Core it serves as"
        );
    }

    /// Fails if another server serves as this server's core now: one core
    /// has one server, which takes its hand-offs and steered connections.
    pub(crate) fn check_free(&self) -> Result<(), Error> {
        match &self.core {
            Some(core) if core.core_group().is_claimed(core.id()) => Err(core_taken(core)),
            _ => Ok(()),
        }
    }

    /// Routes a new call, on the core that accepted it. `steered`: the core
    /// its connection is steered to, if any.
    pub(crate) fn route(&self, head: &mut Parts, steered: Option<CoreId>) -> Routed {
        // The default router: every call runs where it arrives.
        let (Some(route), Some(core)) = (&self.route, &self.core) else {
            return Routed::Placed(Placed::Run { hint: None });
        };
        let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
        let routed = (route.router)(head.uri.path(), &metadata);
        head.headers = metadata.into_headers();
        let key = match routed {
            Route::Key(key) => key,
            Route::Here => return Routed::Placed(Placed::Run { hint: None }),
            Route::Reject(status) => return Routed::Reject(status),
        };
        match route.placement.lookup(key) {
            Lookup::Core(owner) => Routed::Placed(place(core.id(), key, owner, steered)),
            Lookup::Here => Routed::Placed(Placed::Run { hint: None }),
            Lookup::Miss => Routed::Resolve(Resolve {
                key,
                steered,
                answer: route.placement.resolve(key),
            }),
        }
    }

    /// Where a call goes once its placement resolved its key, or `deadline`
    /// passed first (then it runs here, and ends at its deadline).
    pub(crate) async fn resolve(&self, resolve: Resolve, deadline: Option<Instant>) -> Placed {
        let (key, steered, owner) = resolve.answer(deadline).await;
        match (owner, &self.core) {
            (Some(owner), Some(core)) => place(core.id(), key, owner, steered),
            _ => Placed::Run { hint: None },
        }
    }

    /// Answers a call the router rejected, in one header block.
    pub(crate) fn reject<S: ServerStream>(
        &self,
        stream: &mut S,
        content_type: &HeaderValue,
        status: &Status,
    ) {
        refuse(stream, content_type, status);
    }

    /// Hands a call to `owner`, found by [`route`](Self::route). Ready
    /// when the call has ended there.
    pub(crate) fn hand_off<S: ServerStream + Send>(
        &self,
        head: Parts,
        stream: S,
        content_type: &HeaderValue,
        deadline: Option<Instant>,
        owner: Owner,
    ) -> Ended {
        let core = self
            .core
            .as_ref()
            .expect("an owner elsewhere is found only on a core");
        let (ended, call_ended) = ended();
        let parcel = Parcel(Some(Moving {
            head,
            stream: Box::new(stream),
            content_type: content_type.clone(),
            deadline,
            key: owner.key,
            steered: owner.steered,
            origin: core.id(),
            handoffs: 0,
            ended: call_ended,
            span: tracing::Span::current(),
        }));
        forward(core.core_group(), owner.core, parcel);
        ended
    }

    /// A call handed to this core, or handed back to it: runs it here, or
    /// sends it on (back to the core that accepted it when this core no
    /// longer owns its key, or to the new owner when this is the accepting
    /// core), or asks the placement first.
    pub(crate) fn receive(&self, mut parcel: Parcel) -> Arrival {
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone;
        };
        let Some(route) = &self.route else {
            // Nothing here says who owns the key: run it.
            let hint = self.core.as_ref().map(Core::id);
            return match parcel.0.take() {
                Some(moving) => Arrival::Run(moving, hint),
                None => Arrival::Gone,
            };
        };
        let key = moving.key;
        match route.placement.lookup(key) {
            Lookup::Core(owner) => self.settle(parcel, Some(owner)),
            Lookup::Here => self.settle(parcel, None),
            Lookup::Miss => {
                let steered = moving.steered;
                let answer = route.placement.resolve(key);
                Arrival::Resolve(
                    parcel,
                    Resolve {
                        key,
                        steered,
                        answer,
                    },
                )
            }
        }
    }

    /// As [`receive`](Self::receive), once the placement resolved the key.
    pub(crate) async fn receive_resolved(&self, parcel: Parcel, resolve: Resolve) -> Arrival {
        let deadline = parcel.0.as_ref().and_then(|moving| moving.deadline);
        let (_, _, owner) = resolve.answer(deadline).await;
        self.settle(parcel, owner)
    }

    /// Runs a handed call here, or sends it on, now that this core's view
    /// of its owner is `owner` (`None`: no core owns it).
    fn settle(&self, mut parcel: Parcel, owner: Option<CoreId>) -> Arrival {
        let Some(core) = &self.core else {
            return match parcel.0.take() {
                Some(moving) => Arrival::Run(moving, None),
                None => Arrival::Gone,
            };
        };
        let me = core.id();
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone;
        };
        let (origin, steered) = (moving.origin, moving.steered);
        let hint = match owner {
            Some(owner) if owner != me => {
                if origin != me {
                    // A stale view sent the call here: give it back, unread,
                    // to the core that accepted it, to look the owner up
                    // again.
                    send(core.core_group(), origin, parcel);
                } else {
                    forward(core.core_group(), owner, parcel);
                }
                return Arrival::Gone;
            }
            Some(owner) => hint(owner, steered),
            // The accepting core's placement named this core; back on the
            // accepting core itself, nothing named an owner.
            None if origin != me => hint(me, steered),
            None => None,
        };
        match parcel.0.take() {
            Some(moving) => Arrival::Run(moving, hint),
            None => Arrival::Gone,
        }
    }

    /// Starts taking calls handed to this core: claims this server's core,
    /// registers `receiver` for it, and drains the core's inbox. Stops, and
    /// frees the core for another server, when the returned value is
    /// dropped. Fails if another server serves as the core.
    pub(crate) fn serve(
        &self,
        receiver: impl Fn(Parcel) + 'static,
    ) -> Result<Option<Serving>, Error> {
        let Some(core) = self.core.as_ref() else {
            return Ok(None);
        };
        let group = core.core_group();
        let claim = group.claim(core.id()).ok_or_else(|| core_taken(core))?;
        let key = (group.id(), core.id());
        let receiver: Receiver = Rc::new(receiver);
        RECEIVERS.with(|r| r.borrow_mut().insert(key, receiver.clone()));
        let draining = group
            .take_inbox(core.id())
            .map(|inbox| rt::spawn(inbox.run()));
        Ok(Some(Serving {
            _group: group.clone(),
            key,
            receiver,
            _draining: draining,
            _claim: claim,
        }))
    }
}

/// The error for a second server given a core that already has one.
fn core_taken(core: &Core) -> Error {
    Error::Config(format!(
        "core {} of this group already has a server; give each server its own core",
        core.id()
    ))
}

/// Where a call for `key`, whose owner is `owner`, goes from core `me`.
fn place(me: CoreId, key: RouteKey, owner: CoreId, steered: Option<CoreId>) -> Placed {
    if owner == me {
        Placed::Run {
            hint: hint(owner, steered),
        }
    } else {
        Placed::Move(Owner {
            key,
            core: owner,
            steered,
        })
    }
}

/// Takes the calls handed to one core.
type Receiver = Rc<dyn Fn(Parcel)>;

thread_local! {
    /// The servers on this thread that take handed-off calls, by group and
    /// core. On compio-sim every core lives on one thread.
    static RECEIVERS: RefCell<HashMap<(usize, CoreId), Receiver>> =
        RefCell::new(HashMap::new());
}

/// A server taking handed-off calls for its core, until dropped.
pub(crate) struct Serving {
    /// Keeps the group, and so its id, alive while registered.
    _group: CoreGroup,
    key: (usize, CoreId),
    receiver: Receiver,
    /// The task draining the core's inbox, if the server took it.
    _draining: Option<rt::JoinHandle<()>>,
    /// Keeps other servers off the core; dropped last, after the receiver
    /// is gone.
    _claim: CoreClaim,
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = RECEIVERS.try_with(|r| {
            let mut r = r.borrow_mut();
            if r.get(&self.key)
                .is_some_and(|current| Rc::ptr_eq(current, &self.receiver))
            {
                r.remove(&self.key);
            }
        });
    }
}

/// Hands `parcel`, on the core that accepted it, to its owner `to`, unless
/// it was handed on too often already.
fn forward(group: &CoreGroup, to: CoreId, mut parcel: Parcel) {
    let Some(moving) = parcel.0.as_mut() else {
        return;
    };
    if to.get() >= group.len() {
        parcel.refuse(Status::internal(format!(
            "the placement named core {to}, but there are {} cores",
            group.len()
        )));
        return;
    }
    if moving.handoffs >= MAX_HANDOFFS {
        parcel.refuse(Status::unavailable(
            "the owner of the call's route key kept moving",
        ));
        return;
    }
    moving.handoffs += 1;
    send(group, to, parcel);
}

/// Hands `parcel` to core `to`. If that core's inbox is closed, the job (and
/// so the parcel) is dropped, which answers the call with `Unavailable`.
fn send(group: &CoreGroup, to: CoreId, parcel: Parcel) {
    let id = group.id();
    let _ = group.handle(to).send(move || arrive(id, to, parcel));
}

/// Runs on core `core`: gives `parcel` to the server there.
fn arrive(group: usize, core: CoreId, parcel: Parcel) {
    let receiver = RECEIVERS.with(|r| r.borrow().get(&(group, core)).cloned());
    match receiver {
        Some(receiver) => receiver(parcel),
        // No server takes calls for this core here: dropping the parcel
        // answers `Unavailable`.
        None => drop(parcel),
    }
}

/// Marks, in its head's extensions, a call that was handed to another core,
/// so the server's observer can tell (`CallInfo::is_handed_off`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct HandedOff;

/// A call on its way between cores. Dropped without being run, it answers
/// the client with `Unavailable`.
pub(crate) struct Parcel(Option<Moving>);

/// What crosses between cores: everything needed to run the call.
pub(crate) struct Moving {
    pub(crate) head: Parts,
    pub(crate) stream: Box<dyn ServerStream + Send>,
    pub(crate) content_type: HeaderValue,
    pub(crate) deadline: Option<Instant>,
    key: RouteKey,
    /// The core the call's connection is steered to, if any.
    steered: Option<CoreId>,
    /// The core that accepted the call and drives its connection.
    origin: CoreId,
    /// How many times the call was handed to an owner.
    handoffs: u32,
    /// Tells the accepting core when the call ends.
    pub(crate) ended: CallEnded,
    /// The span current where the call arrived (its connection's): the
    /// parent of the call's span on the owner core.
    pub(crate) span: tracing::Span,
}

impl Parcel {
    fn refuse(&mut self, status: Status) {
        if let Some(mut moving) = self.0.take() {
            refuse(&mut moving.stream, &moving.content_type, &status);
        }
    }
}

/// Answers a call that will not run with `status`, in one header block.
fn refuse<S: ServerStream>(stream: &mut S, content_type: &HeaderValue, status: &Status) {
    let answer = trailers_only(
        StatusCode::OK,
        content_type.clone(),
        &mut HeaderMap::new(),
        status,
    );
    let _ = stream.send_headers(answer, true);
}

impl Drop for Parcel {
    fn drop(&mut self) {
        self.refuse(Status::unavailable(
            "the core that owns the call is not serving",
        ));
    }
}

/// A call's stream whose response names the core that owns the call's key:
/// `compio-owner-core` in its first header block, which is the
/// Trailers-Only block when the call ends at once. The handler's own
/// response metadata is untouched; trailers that follow headers get
/// nothing.
pub(crate) struct Hinted<S> {
    pub(crate) inner: S,
    /// The owner core, until the first header block is out.
    pub(crate) hint: Option<CoreId>,
}

impl<S> Hinted<S> {
    pub(crate) fn new(inner: S, hint: Option<CoreId>) -> Self {
        Hinted { inner, hint }
    }
}

impl<S: ServerStream> ServerStream for Hinted<S> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        self.inner.poll_data(cx)
    }

    fn release_capacity(&mut self, n: usize) {
        self.inner.release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_reset(cx)
    }

    fn send_headers(&mut self, mut head: Response<()>, end: bool) -> Result<(), StreamGone> {
        if let Some(owner) = self.hint.take() {
            head.headers_mut()
                .insert(OWNER_CORE, HeaderValue::from(owner.get()));
        }
        self.inner.send_headers(head, end)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        self.inner.poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        self.inner.send_data(chunk)
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        self.inner.send_trailers(trailers)
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        self.inner.finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        self.inner.peer_header_limit()
    }

    fn reset(&mut self, code: u32) {
        self.inner.reset(code);
    }
}

impl ServerStream for Box<dyn ServerStream + Send> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        (**self).poll_data(cx)
    }

    fn release_capacity(&mut self, n: usize) {
        (**self).release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        (**self).poll_reset(cx)
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        (**self).send_headers(head, end)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        (**self).poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        (**self).send_data(chunk)
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        (**self).send_trailers(trailers)
    }

    fn finish_body(&mut self) -> Result<(), StreamGone> {
        (**self).finish_body()
    }

    fn peer_header_limit(&self) -> Option<u32> {
        (**self).peer_header_limit()
    }

    fn reset(&mut self, code: u32) {
        (**self).reset(code);
    }
}

/// The accepting core's view of a call that moved: ready once it has ended.
pub(crate) struct Ended(Arc<Mutex<EndState>>);

/// Ends the call for [`Ended`] when dropped.
pub(crate) struct CallEnded(Arc<Mutex<EndState>>);

#[derive(Default)]
struct EndState {
    ended: bool,
    waker: Option<Waker>,
}

fn ended() -> (Ended, CallEnded) {
    let state = Arc::new(Mutex::new(EndState::default()));
    (Ended(state.clone()), CallEnded(state))
}

impl Future for Ended {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.ended {
            return Poll::Ready(());
        }
        match &mut state.waker {
            Some(waker) => waker.clone_from(cx.waker()),
            None => state.waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl Drop for CallEnded {
    fn drop(&mut self) {
        let waker = {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.ended = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_across_cores() {
        fn assert_send<T: Send>() {}
        assert_send::<Parcel>();
        assert_send::<crate::server::http2::H2ServerStream>();
        assert_send::<CallEnded>();
    }

    /// A server that took its core between `check_free` and `serve` (on
    /// another thread) fails the later one in `serve` itself.
    #[test]
    fn serve_fails_on_a_core_claimed_since_the_check() {
        let core = Core::group(2).nth(1).unwrap();
        let mut routing = CoreRouting::default();
        assert!(routing.check_free().is_ok(), "no core, nothing to claim");
        assert!(matches!(routing.serve(|_| {}), Ok(None)));
        routing.set_core(&core);
        assert!(routing.check_free().is_ok());
        let held = core.core_group().claim(core.id()).unwrap();
        for result in [routing.check_free(), routing.serve(|_| {}).map(drop)] {
            match result {
                Err(Error::Config(message)) => assert_eq!(
                    message,
                    "core 1 of this group already has a server; give each server its own core"
                ),
                other => panic!("expected Error::Config, got {other:?}"),
            }
        }
        drop(held);
        assert!(routing.check_free().is_ok());
    }

    #[test]
    fn no_hint_on_a_connection_steered_to_the_owner() {
        let (one, two) = (CoreId::new(1), CoreId::new(2));
        assert_eq!(hint(one, None), Some(one));
        assert_eq!(hint(one, Some(two)), Some(one));
        assert_eq!(hint(one, Some(one)), None);
    }

    #[test]
    fn place_runs_owned_keys_here_and_moves_the_rest() {
        let (me, other) = (CoreId::new(0), CoreId::new(3));
        let key = RouteKey::from(9);
        assert!(matches!(
            place(me, key, me, None),
            Placed::Run { hint: Some(core) } if core == me
        ));
        assert!(matches!(
            place(me, key, me, Some(me)),
            Placed::Run { hint: None }
        ));
        let Placed::Move(owner) = place(me, key, other, Some(me)) else {
            panic!("another core's key moves");
        };
        assert_eq!(
            (owner.key, owner.core, owner.steered),
            (key, other, Some(me))
        );
    }

    /// A call already answered (an empty parcel) is gone wherever it lands.
    #[test]
    fn an_answered_call_is_gone_wherever_it_lands() {
        let core = Core::group(2).next().unwrap();
        let mut routing = CoreRouting::default();
        assert!(matches!(routing.receive(Parcel(None)), Arrival::Gone));
        assert!(matches!(routing.settle(Parcel(None), None), Arrival::Gone));
        routing.set_core(&core);
        assert!(matches!(
            routing.settle(Parcel(None), Some(core.id())),
            Arrival::Gone
        ));
        // Handing it on, or to a core no server serves, drops it.
        forward(core.core_group(), CoreId::new(1), Parcel(None));
        arrive(core.core_group().id(), CoreId::new(1), Parcel(None));
    }

    /// A server that stops taking handed calls unregisters only its own
    /// receiver, not one registered after it.
    #[test]
    fn a_replaced_receiver_stays_registered() {
        rt::test(|| async {
            let core = Core::group(1).next().unwrap();
            let key = (core.core_group().id(), core.id());
            let registered = || RECEIVERS.with(|r| r.borrow().contains_key(&key));
            let mut routing = CoreRouting::default();
            routing.set_core(&core);
            let first = routing.serve(|_| {}).unwrap();
            let second = routing.serve(|_| {}).unwrap();
            drop(first);
            assert!(registered(), "the second still takes calls");
            drop(second);
            assert!(!registered());
        });
    }

    /// The accepting core waits for a moved call to end, however often it
    /// polls.
    #[test]
    fn a_moved_call_is_waited_for_until_it_ends() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Count(AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let (mut waiting, call_ended) = ended();
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
        drop(call_ended);
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());
    }
}
