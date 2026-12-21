use super::*;

/// `router`, counting its connections and calls on `core` ([`PerCoreServer::stats`]).
pub(super) fn counted(mut router: Router, core: &Core) -> Router {
    router.routes.core.count_on(core);
    router
}

/// The name of core `index`'s thread.
pub(super) fn core_name(index: usize) -> String {
    format!("grpc-compio-core-{index}")
}

/// Starts core `index`, which runs `serve` and records its result in
/// `done`: a core of its own (`rt::spawn_core`: a thread on compio, pinned
/// to `cpu` when there is one, or a simulated core under compio-sim).
/// Returns the thread, if it is one. Dropped unstarted, `done` counts the
/// core as stopped; a thread that can't be pinned stops with the error.
pub(super) fn spawn_core<S, Fut>(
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

/// `rt::spawn_core` for core `index`, whose thread is pinned to `cpu` (when
/// there is one) before its runtime starts; `start` gets the result.
pub(super) fn start_pinned<S, Fut>(
    index: usize,
    cpu: Option<usize>,
    start: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce(io::Result<()>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    rt::spawn_core(index, core_name(index), move || pin(cpu), start)
}

/// Pins the calling thread to `cpu`, if there is one.
pub(super) fn pin(cpu: Option<usize>) -> io::Result<()> {
    match cpu {
        None => Ok(()),
        #[cfg(all(target_os = "linux", not(compio_sim)))]
        Some(cpu) => cpus::pin_current_thread(cpu),
        #[cfg(not(all(target_os = "linux", not(compio_sim))))]
        Some(cpu) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("can't pin to CPU {cpu} here"),
        )),
    }
}

/// Starts core `index`, `core`, for [`PerCore::start`]: it is pinned (when
/// placed), binds `addr` with `SO_REUSEPORT` on its own runtime, reports the
/// result to `bound`, and serves. Returns its thread, or nothing for a
/// simulated core.
pub(super) fn start_core<F>(
    index: usize,
    core: Core,
    addr: SocketAddr,
    factory: &Arc<F>,
    shutdown: &Arc<Shutdown>,
    finished: &Arc<Finished>,
    bound: Arc<Bound>,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    F: Fn(Core) -> Router + Send + Sync + 'static,
{
    let (factory, shutdown) = (factory.clone(), shutdown.clone());
    let done = Done::new(finished);
    start_pinned(index, core.cpu(), move |pinned| async move {
        // coverage: unreachable (os: pinning to a CPU the process may run on fails)
        if let Err(error) = pinned {
            let kind = error.kind();
            bound.set(Err(Error::Io(error)));
            done.record(Err(Error::Io(io::Error::new(
                kind,
                "the core could not be pinned",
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
                    "the core could not bind",
                ))));
                return;
            }
        };
        bound.set(listener.local_addr().map_err(Error::Io));
        let router = counted(factory(core.clone()), &core);
        // The router's TCP options apply to what the listener accepts.
        let listener = listener.with_tcp(router.config.tcp);
        done.record(router.serve_listener(listener, shutdown.wait()).await);
    })
}
