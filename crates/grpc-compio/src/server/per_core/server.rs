use super::*;

impl PerCoreServer {
    /// The address every core listens on; `None` for a server started
    /// with [`PerCore::serve_with`], whose listeners the application made.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }

    /// The CPU each core runs on, by core index: `None` for a core the
    /// kernel schedules freely ([`CpuPlacement::Unpinned`], and every core
    /// under `--cfg compio_sim`).
    pub fn cpus(&self) -> &[Option<usize>] {
        self.stats.cpus()
    }

    /// A live view of what each core is doing: its connections and
    /// calls, and the calls handed between cores. It can be kept, and read
    /// from any thread (for metrics), after the server is gone.
    pub fn stats(&self) -> PerCoreStats {
        self.stats.clone()
    }

    /// Starts a graceful shutdown on every core: no new connections, GOAWAY
    /// to clients, calls in flight finish (within each core's
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace),
    /// when it has one). Returns at once; use
    /// [`join`](Self::join) or [`wait`](Self::wait) to wait.
    pub fn shutdown(&self) {
        self.shutdown.fire(None);
    }

    /// Starts a graceful shutdown on every core, as
    /// [`shutdown`](Self::shutdown) does, but the calls still running
    /// after `grace` are cancelled, whatever each core's
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace)
    /// says: as gRPC C++'s `Server::Shutdown(deadline)`. Only the first
    /// shutdown counts. Returns at once.
    pub fn shutdown_with_grace(&self, grace: Duration) {
        self.shutdown.fire(Some(grace));
    }

    /// Waits for every core to stop, blocking this thread. The async form is
    /// [`wait`](Self::wait). The first error wins.
    ///
    /// # Panics
    ///
    /// With `--cfg compio_sim` when the cores are simulated: blocking the
    /// simulation's thread would stop every core. Use [`wait`](Self::wait).
    pub fn join(self) -> Result<(), Error> {
        assert!(
            !self.threads.is_empty(),
            "grpc-compio: simulated cores can't be joined; use PerCoreServer::wait"
        );
        for thread in self.threads {
            // A core that panicked has recorded it.
            let _ = thread.join();
        }
        self.finished.take_result()
    }

    /// Waits for every core to stop, without blocking the thread: the async
    /// form of [`join`](Self::join), for a caller inside a compio runtime.
    /// The first error wins.
    #[doc(alias = "join")]
    pub async fn wait(self) -> Result<(), Error> {
        poll_fn(|cx| self.finished.poll_done(cx)).await;
        self.finished.take_result()
    }
}
