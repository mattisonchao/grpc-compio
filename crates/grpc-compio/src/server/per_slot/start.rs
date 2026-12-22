use super::*;

impl PerSlot {
    /// [`start`](Self::start), with the free ports port 0 tries coming from
    /// `probe`. With port 0, a port no socket holds, as
    /// [`serve`](Self::serve) binds: the kernel's own pick can be a port
    /// another process holds, and a later slot can lose the port to another
    /// process before it binds. A port lost before every slot bound it is
    /// tried again with another, the slots of the failed try stopped
    /// (#195). compio-sim's sockets need no probe.
    pub(super) async fn start_probing<F>(
        &self,
        addr: SocketAddr,
        factory: Arc<F>,
        probe: &mut dyn FnMut() -> io::Result<u16>,
    ) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> Router + Send + Sync + 'static,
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

    /// [`start`](Self::start) on `addr` as it is, with a new group of slots,
    /// slot `i` on `cpus[i]`.
    pub(super) async fn start_on<F>(
        cpus: &[Option<usize>],
        addr: SocketAddr,
        factory: Arc<F>,
    ) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> Router + Send + Sync + 'static,
    {
        let count = cpus.len();
        let slots = new_slots(cpus)?;
        let stats = PerSlotStats::new(slots[0].slot_group().clone(), cpus.into());
        let mut slots = slots.into_iter();
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(count));
        let mut threads = Vec::with_capacity(count);
        // The first slot first: port 0 picks the port the others share.
        let first = Arc::new(Bound::default());
        threads.extend(start_slot(
            0,
            slots.next().expect("a slot per index"),
            addr,
            &factory,
            &shutdown,
            &finished,
            first.clone(),
        )?);
        let local_addr = match first.wait().await {
            Ok(local_addr) => local_addr,
            Err(error) => {
                // The first slot has stopped; the others never start.
                finished.abandon(count - 1);
                return Err(error);
            }
        };
        let mut server = PerSlotServer {
            local_addr: Some(local_addr),
            stats,
            shutdown,
            threads,
            finished,
        };
        let mut bound = Vec::with_capacity(count - 1);
        for (index, slot) in (1..count).zip(slots) {
            let ready = Arc::new(Bound::default());
            match start_slot(
                index,
                slot,
                local_addr,
                &factory,
                &server.shutdown,
                &server.finished,
                ready.clone(),
            ) {
                Ok(thread) => server.threads.extend(thread),
                // coverage: unreachable (os: the OS refuses to start a thread)
                Err(error) => {
                    // This slot counted itself as stopped (its `Done` was
                    // dropped with the thread that never ran); the ones
                    // after it never start. Stop the slots already serving.
                    server.finished.abandon(count - index - 1);
                    server.shutdown();
                    let _ = server.wait().await;
                    return Err(error);
                }
            }
            bound.push(ready);
        }
        for ready in bound {
            // coverage: unreachable (race: another process takes the port before this slot binds it, or pinning fails; start tries another port)
            if let Err(error) = ready.wait().await {
                server.shutdown();
                let _ = server.wait().await;
                return Err(error);
            }
        }
        Ok(server)
    }

    /// The slots, each with its CPU, and the CPUs: checked before anything
    /// binds.
    pub(super) fn slots(&self) -> Result<(Vec<Slot>, PerSlotStats), Error> {
        let cpus = self.plan()?;
        let slots = new_slots(&cpus)?;
        let stats = PerSlotStats::new(slots[0].slot_group().clone(), cpus.into());
        Ok((slots, stats))
    }

    /// Each slot's CPU, checked before anything binds.
    pub(super) fn plan(&self) -> Result<Vec<Option<usize>>, Error> {
        if self.slots == 0 {
            return Err(Error::Config(
                "a per-slot server needs at least one slot".to_owned(),
            ));
        }
        check_slots(self.slots)?;
        cpus::plan(&self.placement, self.slots)
    }
}

/// A new group of slots, slot `i` on `cpus[i]`.
pub(super) fn new_slots(cpus: &[Option<usize>]) -> Result<Vec<Slot>, Error> {
    let count = u32::try_from(cpus.len())
        // coverage: unreachable (a plan has a CPU per slot, and 2^32 slots can't be planned)
        .map_err(|_| Error::Config(format!("{} slots is too many", cpus.len())))?;
    Ok(Slot::group(count)
        .zip(cpus)
        .map(|(slot, &cpu)| slot.with_cpu(cpu))
        .collect())
}
