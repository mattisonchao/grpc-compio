use super::*;

impl PerSlotServer {
    /// The address the first server listens on, on every slot: the first
    /// of [`local_addrs`](Self::local_addrs). `None` for a server started
    /// with [`PerSlot::serve_with`], whose listeners the application made.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addrs.first().copied()
    }

    /// The address each server listens on, on every slot, in the order the
    /// closure returned the servers: with port 0, the port it got. Empty
    /// for a server started with [`PerSlot::serve_with`].
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.local_addrs
    }

    /// The CPU each slot runs on, by slot index: `None` for a slot the
    /// kernel schedules freely ([`SlotPlacement::Unpinned`], and every slot
    /// under `--cfg compio_sim`).
    pub fn cpus(&self) -> &[Option<usize>] {
        self.stats.cpus()
    }

    /// A live view of what each slot is doing: its connections and
    /// calls, and the calls handed between slots. It can be kept, and read
    /// from any thread (for metrics), after the server is gone.
    pub fn stats(&self) -> PerSlotStats {
        self.stats.clone()
    }

    /// Starts a graceful shutdown on every slot: no new connections, GOAWAY
    /// to clients, calls in flight finish (within each slot's
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace),
    /// when it has one). Returns at once; use
    /// [`join`](Self::join) or [`wait`](Self::wait) to wait.
    pub fn shutdown(&self) {
        self.shutdown.fire(None);
    }

    /// Starts a graceful shutdown on every slot, as
    /// [`shutdown`](Self::shutdown) does, but the calls still running
    /// after `grace` are cancelled, whatever each slot's
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace)
    /// says: as gRPC C++'s `Server::Shutdown(deadline)`. Only the first
    /// shutdown counts. Returns at once.
    pub fn shutdown_with_grace(&self, grace: Duration) {
        self.shutdown.fire(Some(grace));
    }

    /// Waits for every slot to stop, blocking this thread. The async form is
    /// [`wait`](Self::wait). The first error wins.
    ///
    /// # Panics
    ///
    /// With `--cfg compio_sim` when the slots are simulated: blocking the
    /// simulation's thread would stop every slot. Use [`wait`](Self::wait).
    pub fn join(self) -> Result<(), Error> {
        assert!(
            !self.threads.is_empty(),
            "grpc-compio: simulated cores can't be joined; use PerSlotServer::wait"
        );
        for thread in self.threads {
            // A slot that panicked has recorded it.
            let _ = thread.join();
        }
        self.finished.take_result()
    }

    /// Waits for every slot to stop, without blocking the thread: the async
    /// form of [`join`](Self::join), for a caller inside a compio runtime.
    /// The first error wins.
    #[doc(alias = "join")]
    pub async fn wait(self) -> Result<(), Error> {
        poll_fn(|cx| self.finished.poll_done(cx)).await;
        self.finished.take_result()
    }
}
