//! Server-side redirect: a call that arrives on a core that doesn't own its
//! key is handed, unread, to the core that does.
//!
//! The accepting core keeps the connection. It computes the call's key and
//! its owner, and if the owner is another core, it sends that core the call's
//! head and stream through the owner's [`Inbox`](super::Inbox). The owner
//! runs the call through its own services, as if it had accepted it: its
//! handler, deadline, observer and flow control are the same as for a call
//! that arrived there. Every frame still passes through the accepting core,
//! which drives the connection.
//!
//! A custom placement can move a key while a call is on its way. The owner
//! then looks the key up again, and if it no longer owns it, sends the call
//! back, still unread, to the accepting core, which looks up the owner again.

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
use crate::routing::CoreGroup;
use crate::routing::service::{self, PlacementService, Stamped};
use crate::routing::{CoreId, Placement};
use crate::server::stream::{ServerStream, StreamGone};
use crate::server::trailers_only;
use crate::{Status, rt};

/// How many times one call may be handed to an owner before it fails with
/// `Unavailable`: the first hand-off, and three more after bounces.
const MAX_HANDOFFS: u32 = 4;

/// Computes a call's route key from its method path and request metadata.
type KeyFn = dyn Fn(&str, &MetadataMap) -> Option<u64>;

/// Accepts or refuses a new call by its method path and request metadata.
type TapFn = dyn Fn(&str, &MetadataMap) -> Result<(), Status>;

/// A server's core routing: the group and core it serves on, and how it
/// finds each call's owner. Empty (every call runs where it arrives) unless
/// the builder set it.
#[derive(Clone, Default)]
pub(crate) struct CoreRouting {
    core: Option<(CoreGroup, CoreId)>,
    route: Option<Rc<RouteBy>>,
    tap: Option<Rc<TapFn>>,
}

struct RouteBy {
    placement: Arc<dyn Placement>,
    key: Box<KeyFn>,
}

impl fmt::Debug for CoreRouting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreRouting")
            .field("core", &self.core.as_ref().map(|(_, me)| *me))
            .field("cores", &self.core.as_ref().map(|(group, _)| group.len()))
            .field("route_by", &self.route.is_some())
            .field("tap", &self.tap.is_some())
            .finish()
    }
}

/// The other core that owns a call's route key.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Owner {
    key: u64,
    core: CoreId,
}

/// Where a new call goes.
pub(crate) enum Dispatched<S> {
    /// It runs on this core.
    Here(Parts, S),
    /// It went to another core. Ready when the call has ended there.
    Moved(Ended),
}

impl CoreRouting {
    pub(crate) fn set_core(&mut self, group: &CoreGroup, me: CoreId) {
        assert!(
            me.get() < group.len(),
            "core {me} is out of range (the group has {} cores)",
            group.len()
        );
        self.core = Some((group.clone(), me));
    }

    pub(crate) fn set_route(
        &mut self,
        placement: impl Placement,
        key: impl Fn(&str, &MetadataMap) -> Option<u64> + 'static,
    ) {
        self.route = Some(Rc::new(RouteBy {
            placement: Arc::new(placement),
            key: Box::new(key),
        }));
    }

    pub(crate) fn set_tap(
        &mut self,
        tap: impl Fn(&str, &MetadataMap) -> Result<(), Status> + 'static,
    ) {
        self.tap = Some(Rc::new(tap));
    }

    /// Runs the tap on a new call, before anything else is spent on it.
    /// False when the tap refused the call; it is answered already.
    pub(crate) fn admit<S: ServerStream>(
        &self,
        head: &mut Parts,
        stream: &mut S,
        content_type: &HeaderValue,
    ) -> bool {
        let Some(tap) = &self.tap else {
            return true;
        };
        let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
        let verdict = tap(head.uri.path(), &metadata);
        head.headers = metadata.into_headers();
        match verdict {
            Ok(()) => true,
            Err(status) => {
                refuse(stream, content_type, &status);
                false
            }
        }
    }

    /// The placement service of this server's core, when it routes calls.
    pub(crate) fn placement_service(&self) -> Option<PlacementService> {
        let (route, (group, me)) = (self.route.as_ref()?, self.core.as_ref()?);
        Some(PlacementService {
            group: group.clone(),
            me: *me,
            placement: route.placement.clone(),
        })
    }

    /// Records `port` as the port only this server's core listens on,
    /// until the returned guard is dropped.
    pub(crate) fn register_port(&self, port: u16) -> Option<PortGuard> {
        let (group, me) = self.core.as_ref()?;
        group.set_core_port(*me, port);
        Some(PortGuard(group.clone(), *me))
    }

    /// Checks the settings before serving.
    pub(crate) fn check(&self) {
        assert!(
            self.route.is_none() || self.core.is_some(),
            "Server::route_by needs Server::core_group"
        );
    }

    /// Sends a new call on to its owner, or keeps it here: here when it has
    /// no key, the key has no owner, or this core owns it.
    pub(crate) fn dispatch<S: ServerStream + Send>(
        &self,
        mut head: Parts,
        stream: S,
        content_type: &HeaderValue,
        deadline: Option<Instant>,
    ) -> Dispatched<S> {
        match self.owner_elsewhere(&mut head) {
            None => Dispatched::Here(head, stream),
            Some(owner) => {
                Dispatched::Moved(self.hand_off(head, stream, content_type, deadline, owner))
            }
        }
    }

    /// The call's key and the other core that owns it, when it should run
    /// elsewhere; `None` to run it here (no key, no owner, or this core).
    pub(crate) fn owner_elsewhere(&self, head: &mut Parts) -> Option<Owner> {
        let (route, (_, me)) = (self.route.as_ref()?, self.core.as_ref()?);
        let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
        let key = (route.key)(head.uri.path(), &metadata);
        head.headers = metadata.into_headers();
        let key = key?;
        match route.placement.core_of(key) {
            Some(core) if core != *me => Some(Owner { key, core }),
            _ => None,
        }
    }

    /// Hands a call to `owner`, found by [`owner_elsewhere`](Self::owner_elsewhere).
    /// Ready when the call has ended there.
    pub(crate) fn hand_off<S: ServerStream + Send>(
        &self,
        head: Parts,
        stream: S,
        content_type: &HeaderValue,
        deadline: Option<Instant>,
        Owner { key, core: owner }: Owner,
    ) -> Ended {
        let (route, (group, me)) = match (&self.route, &self.core) {
            (Some(route), Some(core)) => (route, core),
            _ => unreachable!("an owner is found only with core routing"),
        };
        let (ended, call_ended) = ended();
        let stamp = service::stamp(group.len(), route.placement.version());
        let parcel = Parcel(Some(Moving {
            head,
            stream: Box::new(Stamped {
                inner: stream,
                stamp,
            }),
            content_type: content_type.clone(),
            deadline,
            key,
            origin: *me,
            handoffs: 0,
            ended: call_ended,
            span: tracing::Span::current(),
        }));
        forward(group, owner, parcel);
        ended
    }

    /// A call handed to this core, or handed back to it. Returns it to run
    /// here, or sends it on: back to the core that accepted it when this
    /// core no longer owns its key, or to the new owner when this is the
    /// accepting core.
    pub(crate) fn receive(&self, mut parcel: Parcel) -> Option<Moving> {
        let Some((group, me)) = &self.core else {
            return parcel.0.take();
        };
        let moving = parcel.0.as_mut()?;
        let owner = self
            .route
            .as_ref()
            .and_then(|route| route.placement.core_of(moving.key));
        let owner = match owner {
            Some(owner) if owner != *me => owner,
            // This core owns the key, or nothing here says who does.
            _ => return parcel.0.take(),
        };
        if moving.origin != *me {
            // A stale view sent the call here: give it back, unread, to the
            // core that accepted it, to look the owner up again.
            let origin = moving.origin;
            send(group, origin, parcel);
        } else {
            forward(group, owner, parcel);
        }
        None
    }

    /// Starts taking calls handed to this core: registers `receiver` for
    /// this server's core, and drains the core's inbox unless the
    /// application took it. Stops when the returned value is dropped.
    pub(crate) fn serve(&self, receiver: impl Fn(Parcel) + 'static) -> Option<Serving> {
        let (group, me) = self.core.as_ref()?;
        let key = (group.id(), *me);
        let receiver: Receiver = Rc::new(receiver);
        RECEIVERS.with(|r| r.borrow_mut().insert(key, receiver.clone()));
        let draining = group.take_inbox(*me).map(|inbox| rt::spawn(inbox.run()));
        Some(Serving {
            _group: group.clone(),
            key,
            receiver,
            _draining: draining,
        })
    }
}

/// Takes the calls handed to one core.
type Receiver = Rc<dyn Fn(Parcel)>;

thread_local! {
    /// The servers on this thread that take handed-off calls, by group and
    /// core. Under the deterministic runtime every core lives on one thread.
    static RECEIVERS: RefCell<HashMap<(usize, CoreId), Receiver>> =
        RefCell::new(HashMap::new());
}

/// Clears a core's port in its group when its server stops.
pub(crate) struct PortGuard(CoreGroup, CoreId);

impl Drop for PortGuard {
    fn drop(&mut self) {
        self.0.set_core_port(self.1, 0);
    }
}

/// A server taking handed-off calls for its core, until dropped.
pub(crate) struct Serving {
    /// Keeps the group, and so its id, alive while registered.
    _group: CoreGroup,
    key: (usize, CoreId),
    receiver: Receiver,
    /// The task draining the core's inbox, if the server took it.
    _draining: Option<rt::JoinHandle<()>>,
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

/// A call on its way between cores. Dropped without being run, it answers
/// the client with `Unavailable`.
pub(crate) struct Parcel(Option<Moving>);

/// What crosses between cores: everything needed to run the call.
pub(crate) struct Moving {
    pub(crate) head: Parts,
    pub(crate) stream: Box<dyn ServerStream + Send>,
    pub(crate) content_type: HeaderValue,
    pub(crate) deadline: Option<Instant>,
    key: u64,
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

    fn peer_header_limit(&self) -> Option<u32> {
        (**self).peer_header_limit()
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
}
