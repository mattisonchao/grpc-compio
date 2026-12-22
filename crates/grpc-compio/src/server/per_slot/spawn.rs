use super::*;

/// `router`, counting its connections and calls on `slot` ([`PerSlotServer::stats`]).
pub(super) fn counted(mut router: Router, slot: &Slot) -> Router {
    router.routes.slot.count_on(slot);
    router
}

/// The name of slot `index`'s thread.
pub(super) fn slot_name(index: usize) -> String {
    format!("grpc-compio-slot-{index}")
}

/// Starts slot `index`, which runs `serve` and records its result in
/// `done`: a slot of its own (`rt::spawn_slot`: a thread on compio, pinned
/// to `cpu` when there is one, or a simulated core under compio-sim).
/// Returns the thread, if it is one. Dropped unstarted, `done` counts the
/// slot as stopped; a thread that can't be pinned stops with the error.
pub(super) fn spawn_slot<S, Fut>(
    index: usize,
    cpu: Option<usize>,
    done: Done,
    serve: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + 'static,
{
    start_pinned(index, cpu, move |pinned| async move {
        done.record(match pinned {
            Ok(()) => serve().await,
            // coverage: unreachable (os: pinning to a CPU the process may run on fails)
            Err(error) => Err(Error::Io(error)),
        });
    })
}

/// `rt::spawn_slot` for slot `index`, whose thread is pinned to `cpu` (when
/// there is one) as its runtime is built; `start` gets whether the pin
/// took.
pub(super) fn start_pinned<S, Fut>(
    index: usize,
    cpu: Option<usize>,
    start: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce(io::Result<()>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    rt::spawn_slot(index, slot_name(index), cpu, start)
}

/// Starts slot `index`, `slot`, for [`PerSlot::start`]: it is pinned (when
/// placed), binds `addr` with `SO_REUSEPORT` on its own runtime, reports the
/// result to `bound`, and serves. Returns its thread, or nothing for a
/// simulated core.
pub(super) fn start_slot<F>(
    index: usize,
    slot: Slot,
    addr: SocketAddr,
    factory: &Arc<F>,
    shutdown: &Arc<Shutdown>,
    finished: &Arc<Finished>,
    bound: Arc<Bound>,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    F: Fn(Slot) -> Router + Send + Sync + 'static,
{
    let (factory, shutdown) = (factory.clone(), shutdown.clone());
    let done = Done::new(finished);
    start_pinned(index, slot.cpu(), move |pinned| async move {
        // coverage: unreachable (os: pinning to a CPU the process may run on fails)
        if let Err(error) = pinned {
            let kind = error.kind();
            bound.set(Err(Error::Io(error)));
            done.record(Err(Error::Io(io::Error::new(
                kind,
                "the slot could not be pinned",
            ))));
            return;
        }
        let listener = match Listener::bind(addr, ListenerOptions::new().reuse_port(true)).await {
            Ok(listener) => listener,
            Err(source) => {
                let kind = source.kind();
                bound.set(Err(Error::Bind { addr, source }));
                done.record(Err(Error::Io(io::Error::new(
                    kind,
                    "the slot could not bind",
                ))));
                return;
            }
        };
        bound.set(listener.local_addr().map_err(Error::Io));
        let router = counted(factory(slot.clone()), &slot);
        // The router's TCP options apply to what the listener accepts.
        let listener = listener.with_tcp(router.config.tcp);
        done.record(router.serve_listener(listener, shutdown.wait()).await);
    })
}
