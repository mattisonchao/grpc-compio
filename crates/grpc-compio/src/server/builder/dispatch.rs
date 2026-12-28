use super::*;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

/// Where a call came from, as far as the server knows: the span of the
/// hand-off it came through, and its connection in channelz.
#[derive(Clone, Copy, Default)]
pub(in crate::server) struct CallSource<'a> {
    pub(in crate::server) parent: Option<&'a tracing::Span>,
    pub(in crate::server) socket: Option<&'a Rc<SocketCounters>>,
}

/// Fails a checked call with `status` before anything runs it; the
/// observer sees it start and end.
pub(in crate::server) fn refuse_call<S: ServerStream>(
    mut head: http::request::Parts,
    mut stream: S,
    content_type: HeaderValue,
    status: Status,
    routes: &Rc<SlotRoutes>,
) {
    let path = head.uri.path();
    let call_type = routes
        .route(authority_of(&head), path)
        .and_then(|service| service.call_type(path));
    let observed = routes.observer.start(&mut head, call_type, None, None);
    let mut no_metadata = HeaderMap::new();
    let answer = trailers_only(StatusCode::OK, content_type, &mut no_metadata, &status);
    let _ = stream.send_headers(answer, true);
    if let Some(observed) = observed {
        observed.end(&status);
    }
}

/// Runs a checked call: on a task of its own when a service serves its
/// path, otherwise answered `Unimplemented` at once. `open` is called (and
/// its value kept until the call ends) only when the call runs. The call's
/// span is a child of `from.parent` (for a handed call, the span current where
/// it arrived), or else of the current span.
pub(in crate::server) fn start_call<S: ServerStream, G: 'static>(
    mut head: http::request::Parts,
    mut stream: S,
    content_type: HeaderValue,
    deadline: Option<Instant>,
    routes: &Rc<SlotRoutes>,
    from: CallSource<'_>,
    open: impl FnOnce() -> G,
) {
    // compio-sim's timing records (`rt::sim::timing`) see every call arrive.
    #[cfg(compio_sim)]
    crate::rt::sim::timing::arrival(
        head.uri.path(),
        head.extensions
            .get::<CallArrived>()
            .map(|arrived| arrived.0),
        deadline,
        &head.headers,
    );
    // compio-sim's RPC faults (`rt::sim::fault`) come first: the call is
    // answered with a status, reset, held until its deadline, or delayed.
    #[cfg(compio_sim)]
    let delay = match crate::rt::sim::fault::server_call(head.uri.path()) {
        // The site takes no GoAway.
        None | Some(Act::GoAway) => None,
        Some(Act::Fail(status)) => return refuse_call(head, stream, content_type, status, routes),
        Some(Act::Reset(code)) => return stream.reset(code),
        Some(Act::Wait(None)) => return stall(stream, deadline),
        Some(Act::Wait(delay)) => delay,
    };
    // An overloaded slot sheds the call before spending anything on it.
    let running = match routes.load.run() {
        Ok(running) => running,
        Err(status) => {
            let peer = head.extensions.get::<ConnectInfo>().and_then(|i| i.remote);
            tracing::debug!(peer = peer.map(tracing::field::display), "call shed");
            routes.observer.overload(OverloadEvent::CallShed { peer });
            return refuse_call(head, stream, content_type, status, routes);
        }
    };
    // So does a slot that holds its memory budget of request bytes.
    let buffered = match routes.load.buffer() {
        Ok(buffered) => buffered,
        Err(status) => {
            let peer = head.extensions.get::<ConnectInfo>().and_then(|i| i.remote);
            tracing::debug!(
                peer = peer.map(tracing::field::display),
                "call shed past the memory budget"
            );
            routes
                .observer
                .overload(OverloadEvent::CallOverMemoryBudget { peer });
            return refuse_call(head, stream, content_type, status, routes);
        }
    };
    let path = head.uri.path();
    let service = routes.route(authority_of(&head), path).cloned();
    let call_type = service.as_ref().and_then(|service| service.call_type(path));
    let peer = head
        .extensions
        .get::<ConnectInfo>()
        .and_then(|info| info.remote);
    let arrived = head
        .extensions
        .get::<CallArrived>()
        .map(|arrived| arrived.0);
    let mut trace = CallTrace::server(path, peer, call_type, from.parent, arrived);
    if let Some(propagator) = &routes.propagator {
        let metadata =
            crate::metadata::MetadataMap::from_headers(std::mem::take(&mut head.headers));
        propagator.0.extract(&metadata, trace.span());
        head.headers = metadata.into_headers();
    }
    // Observers start in the call's span, so what they record joins it.
    let observed = trace.span().in_scope(|| {
        routes
            .observer
            .start(&mut head, call_type, deadline, from.socket)
    });
    // The authorization policy comes first: a denied client learns nothing
    // about which methods exist.
    // A call read for its router passed the policy then, on this server: it
    // isn't checked, and audited, twice.
    let authorized = stream.read_ahead().is_some_and(|ahead| ahead.authorized);
    let denied = if authorized {
        None
    } else {
        routes.authz.check(&head).err()
    };
    let service = if denied.is_some() { None } else { service };
    match service {
        Some(service) => {
            let open = open();
            if service.is_shielded() {
                stream.shield();
            }
            let mut state = CallState::new(stream, content_type, DEFAULT_MAX_RECV_MESSAGE_SIZE);
            #[cfg(compio_sim)]
            state.inject_faults(crate::rt::sim::fault::server_messages(head.uri.path()));
            state.observe(observed);
            if let Some(held) = buffered {
                let observer = routes.observer.clone();
                state.count_against(Budget::new(held, observer, peer));
            }
            // What was read for the router, if anything, is the first to
            // take.
            state.preload();
            let span = trace.span().clone();
            state.trace(trace);
            let panics = (routes.handler_panics, routes.panicked.clone());
            let route = Route {
                service,
                interceptors: routes.interceptors.get().cloned(),
                call_type,
            };
            let task = run_call(
                route,
                head,
                state,
                (deadline, routes.stop.clone()),
                panics,
                (open, running, routes.slot.open(Gauge::Calls)),
            );
            #[cfg(compio_sim)]
            let task = async move {
                if let Some(delay) = delay {
                    rt::sleep(delay).await;
                }
                task.await;
            };
            rt::spawn(task.instrument(span)).detach();
        }
        None => {
            let status = denied.unwrap_or_else(|| {
                Status::unimplemented(format!("unknown service {}", service_name(head.uri.path())))
            });
            let mut no_metadata = HeaderMap::new();
            let answer = trailers_only(StatusCode::OK, content_type, &mut no_metadata, &status);
            let _ = stream.send_headers(answer, true);
            trace.end(&status);
            if let Some(observed) = observed {
                observed.end(&status);
            }
        }
    }
}

/// `package.Service` of `/package.Service/Method`; the whole path when it
/// has no such shape.
pub(super) fn service_name(path: &str) -> &str {
    split_path(path).map_or(path, |(service, _)| service)
}

/// `/package.Service/Method` as (`package.Service`, `Method`).
pub(super) fn split_path(path: &str) -> Option<(&str, &str)> {
    path.strip_prefix('/')?.rsplit_once('/')
}

/// The call's `:authority`, or its `Host` header (HTTP/1.1), as
/// [`Call::authority`] reads it.
pub(in crate::server) fn authority_of(head: &http::request::Parts) -> Option<&str> {
    match head.uri.authority() {
        Some(authority) => Some(authority.as_str()),
        None => head
            .headers
            .get(http::header::HOST)
            .and_then(|host| host.to_str().ok()),
    }
}

/// [`authority_of`] as the extension behind `Request::authority` on the
/// server; `None` when the client named none, or a `Host` that is no
/// authority.
pub(in crate::server) fn received_authority(
    head: &http::request::Parts,
) -> Option<crate::request::ReceivedAuthority> {
    let authority = match head.uri.authority() {
        Some(authority) => authority.clone(),
        None => {
            let host = head.headers.get(http::header::HOST)?;
            http::uri::Authority::try_from(host.as_bytes()).ok()?
        }
    };
    Some(crate::request::ReceivedAuthority(authority))
}

/// Where a call goes: its service, the interceptors before it, and its kind.
pub(super) struct Route {
    pub(super) service: Rc<dyn DynService>,
    pub(super) interceptors: Option<Rc<[Rc<dyn crate::service::DynInterceptor>]>>,
    pub(super) call_type: Option<CallType>,
}

/// Cancels the children of a call when dropped, unless emptied first.
pub(super) struct CancelChildren(Option<ParentCall>);

impl Drop for CancelChildren {
    fn drop(&mut self) {
        if let Some(parent) = self.0.take() {
            parent.cancel();
        }
    }
}

pin_project_lite::pin_project! {
    /// One call, from the handler's start to the status going out, or until
    /// `cancel` fires (the shutdown's grace passed). `_open` lives as long as
    /// the call. A handler that panics ends the call `Unknown`; then `panics`
    /// says what becomes of the panic.
    ///
    /// A struct rather than an `async fn`, so each part is stored once: an
    /// `async fn` keeps the space of its arguments in every state, and the
    /// call's task is moved several times when it is spawned (#256).
    pub(super) struct RunCall<S, D, H, G>
    where
        S: ServerStream,
    {
        #[pin]
        drive: Drive<S, D, H>,
        // Dropped in this order when the task ends: the call's state, then
        // what the call kept open.
        state: Rc<RefCell<CallState<S>>>,
        method: http::Uri,
        cancels_children: CancelChildren,
        panics: (HandlerPanics, Rc<PanicSlot>),
        _open: G,
    }
}

/// The [`RunCall`] for a call to `route`, which `stop` ends when the
/// server shuts down.
pub(super) fn run_call<S: ServerStream, G>(
    route: Route,
    mut head: http::request::Parts,
    state: CallState<S>,
    (deadline, stop): (Option<Instant>, Rc<CallStop>),
    panics: (HandlerPanics, Rc<PanicSlot>),
    open: G,
) -> RunCall<S, impl Future<Output = ()>, impl Future<Output = Status>, G> {
    let cancel = stop.watch();
    // A shielded service's handler may outlive its connection: the slot
    // serves on until it ends.
    let shield = route
        .service
        .is_shielded()
        .then(|| Shield::new(stop.shield()));
    let method = head.uri.clone();
    // Children the handler propagates from its request are cancelled
    // with the call, also when this task is dropped (the server stops).
    let parent = ParentCall::default();
    head.extensions.insert(parent.clone());
    // The handler of a shielded service finds its token with the request.
    if let Some(shield) = &shield {
        head.extensions.insert(shield.caller.clone());
    }
    let cancels_children = CancelChildren(Some(parent));
    let state = Rc::new(RefCell::new(state));
    let Route {
        service,
        interceptors,
        call_type,
    } = route;
    let call = Call::new(
        head,
        deadline,
        call_type,
        stop,
        state.clone() as Rc<dyn CallHandle>,
    );
    // Made on the first poll, so a panic while making it is caught too.
    let handler = async move {
        match &interceptors {
            None => service.call(call).await,
            Some(interceptors) => Next::new(interceptors, &*service).run(call).await,
        }
    };
    RunCall {
        drive: drive(state.clone(), deadline, (cancel, shield), handler),
        state,
        method,
        cancels_children,
        panics,
        _open: open,
    }
}

impl<S, D, H, G> Future for RunCall<S, D, H, G>
where
    S: ServerStream,
    D: Future<Output = ()>,
    H: Future<Output = Status>,
{
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        let outcome = ready!(this.drive.poll(cx));
        let mut children = std::mem::replace(this.cancels_children, CancelChildren(None));
        if matches!(
            outcome,
            Outcome::Done(_) | Outcome::Lost(_) | Outcome::Panicked(_)
        ) {
            // A call that ends normally cancels nothing, as gRPC C++; nor
            // does a shielded handler that ran on after its caller.
            children.0 = None;
        }
        drop(children);
        let (mode, slot) = &*this.panics;
        let payload = match outcome {
            Outcome::Panicked(payload) => {
                this.state
                    .borrow_mut()
                    .finish(Outcome::Panicked(Box::new(())));
                payload
            }
            outcome => {
                // The handler may keep its request stream; from now on it reads
                // an ended call.
                let mut state = this.state.borrow_mut();
                state.finish(outcome);
                // A hook that panicked ended the call `Unknown` and was logged;
                // its panic goes where a handler's would.
                if let Some(payload) = state.take_hook_panic()
                    && *mode == HandlerPanics::Propagate
                {
                    slot.put(payload);
                }
                return Poll::Ready(());
            }
        };
        tracing::error!(
            method = this.method.path(),
            panic = panic_message(payload.as_ref()),
            propagate = *mode == HandlerPanics::Propagate,
            "a handler panicked; the call ended UNKNOWN",
        );
        if *mode == HandlerPanics::Propagate {
            slot.put(payload);
        }
        Poll::Ready(())
    }
}

/// Holds a call's stream without a word until its deadline, then drops it:
/// `Fault::Stall` at `grpc.server.call`.
#[cfg(compio_sim)]
pub(super) fn stall<S: ServerStream>(stream: S, deadline: Option<Instant>) {
    rt::spawn(async move {
        let _held = stream;
        match deadline {
            Some(deadline) => rt::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    })
    .detach();
}
