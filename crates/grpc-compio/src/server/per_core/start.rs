use super::*;

impl PerCore {
    /// [`start`](Self::start), with the free ports port 0 tries coming from
    /// `probe`. With port 0, a port no socket holds, as
    /// [`serve`](Self::serve) binds: the kernel's own pick can be a port
    /// another process holds, and a later core can lose the port to another
    /// process before it binds. A port lost before every core bound it is
    /// tried again with another, the cores of the failed try stopped
    /// (#195). compio-sim's sockets need no probe.
    pub(super) async fn start_probing<F>(
        &self,
        addr: SocketAddr,
        factory: Arc<F>,
        probe: &mut dyn FnMut() -> io::Result<u16>,
    ) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        let cpus = self.plan()?;
        if cfg!(compio_sim) || addr.port() != 0 {
            return Self::start_on(&cpus, addr, factory).await;
        }
        let mut tries = 0;
        loop {
            let port = probe().map_err(|source| Error::Bind { addr, source })?;
            tries += 1;
            let addr = SocketAddr::new(addr.ip(), port);
            match Self::start_on(&cpus, addr, factory.clone()).await {
                // Lost to another process: another port, unless out of tries.
                Err(Error::Bind { source, .. })
                    if source.kind() == io::ErrorKind::AddrInUse && tries < PORT_TRIES => {}
                started => return started,
            }
        }
    }

    /// [`start`](Self::start) on `addr` as it is, with a new group of cores,
    /// core `i` on `cpus[i]`.
    pub(super) async fn start_on<F>(
        cpus: &[Option<usize>],
        addr: SocketAddr,
        factory: Arc<F>,
    ) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        let count = cpus.len();
        let cores = new_cores(cpus)?;
        let stats = PerCoreStats::new(cores[0].core_group().clone(), cpus.into());
        let mut cores = cores.into_iter();
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(count));
        let mut threads = Vec::with_capacity(count);
        // The first core first: port 0 picks the port the others share.
        let first = Arc::new(Bound::default());
        threads.extend(start_core(
            0,
            cores.next().expect("a core per index"),
            addr,
            &factory,
            &shutdown,
            &finished,
            first.clone(),
        )?);
        let local_addr = match first.wait().await {
            Ok(local_addr) => local_addr,
            Err(error) => {
                // The first core has stopped; the others never start.
                finished.abandon(count - 1);
                return Err(error);
            }
        };
        let mut server = PerCoreServer {
            local_addr: Some(local_addr),
            stats,
            shutdown,
            threads,
            finished,
        };
        let mut bound = Vec::with_capacity(count - 1);
        for (index, core) in (1..count).zip(cores) {
            let slot = Arc::new(Bound::default());
            match start_core(
                index,
                core,
                local_addr,
                &factory,
                &server.shutdown,
                &server.finished,
                slot.clone(),
            ) {
                Ok(thread) => server.threads.extend(thread),
                // coverage: unreachable (os: the OS refuses to start a thread)
                Err(error) => {
                    // This core counted itself as stopped (its `Done` was
                    // dropped with the thread that never ran); the ones
                    // after it never start. Stop the cores already serving.
                    server.finished.abandon(count - index - 1);
                    server.shutdown();
                    let _ = server.wait().await;
                    return Err(error);
                }
            }
            bound.push(slot);
        }
        for slot in bound {
            // coverage: unreachable (race: another process takes the port before this core binds it, or pinning fails; start tries another port)
            if let Err(error) = slot.wait().await {
                server.shutdown();
                let _ = server.wait().await;
                return Err(error);
            }
        }
        Ok(server)
    }

    /// The cores, each with its CPU, and the CPUs: checked before anything
    /// binds.
    pub(super) fn cores(&self) -> Result<(Vec<Core>, PerCoreStats), Error> {
        let cpus = self.plan()?;
        let cores = new_cores(&cpus)?;
        let stats = PerCoreStats::new(cores[0].core_group().clone(), cpus.into());
        Ok((cores, stats))
    }

    /// Each core's CPU, checked before anything binds.
    pub(super) fn plan(&self) -> Result<Vec<Option<usize>>, Error> {
        if self.cores == 0 {
            return Err(Error::Config(
                "a per-core server needs at least one core".to_owned(),
            ));
        }
        check_cores(self.cores)?;
        cpus::plan(&self.placement, self.cores)
    }
}

/// A new group of cores, core `i` on `cpus[i]`.
pub(super) fn new_cores(cpus: &[Option<usize>]) -> Result<Vec<Core>, Error> {
    let count = u32::try_from(cpus.len())
        // coverage: unreachable (a plan has a CPU per core, and 2^32 cores can't be planned)
        .map_err(|_| Error::Config(format!("{} cores is too many", cpus.len())))?;
    Ok(Core::group(count)
        .zip(cpus)
        .map(|(core, &cpu)| core.with_cpu(cpu))
        .collect())
}
