//! Starting several servers on every slot ([`PerSlot::serve`] and
//! [`PerSlot::start`]).
//!
//! Every slot runs the closure on its own thread and reports its servers'
//! addresses. The start binds slot 0's addresses on every slot (with
//! `SO_REUSEPORT`; port 0 picks one free port per server, shared by the
//! slots), then hands each slot that reported its sockets; the slot checks
//! its servers serve the same addresses, and reports ready. Only once every
//! slot is ready does any serve, so a misconfigured slot stops the start
//! before anything serves.
//!
//! No slot can hold the start up for long: each must be ready within the
//! startup timeout. Slot 0 that isn't fails the start. Another slot that
//! isn't is given up on: its sockets are closed (no connection lands on
//! it), its inbox is closed (no hand-off waits for it), it is left out of
//! `join`, and the others serve.

use super::slot_body::{Shape, SlotStart, Sockets, run};
use super::*;

impl PerSlot {
    /// Starts every slot serving the servers `factory` returns for it.
    pub(super) async fn start_servers<F, S>(&self, factory: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> S + Send + Sync + 'static,
        S: IntoIterator<Item = Router>,
    {
        let (slots, stats) = self.slots()?;
        let count = slots.len();
        let factory = Arc::new(factory);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(count));
        let deadline = rt::now() + self.startup_timeout;
        let mut started = Started::default();
        for slot in slots {
            if let Err(error) = started.spawn(slot, &factory, &finished, &shutdown) {
                return Err(started.abort(error, &finished, count).await); // coverage: unreachable (os: a slot's thread fails to start)
            }
        }

        // Slot 0's servers name the addresses.
        let first = &started.slots[0];
        let shapes = match first.shapes.wait_until(deadline).await {
            Some(Ok(shapes)) => shapes,
            Some(Err(error)) => return Err(started.abort(error, &finished, count).await),
            None => {
                let error = self.stuck(0);
                return Err(started.abort(error, &finished, count).await);
            }
        };
        let (local_addrs, per_slot) = match bind_all(&shapes, count) {
            Ok(bound) => bound,
            Err(error) => return Err(started.abort(error, &finished, count).await),
        };

        // Each slot gets its sockets once it reported its servers; a slot
        // that doesn't in time gets none.
        let mut stuck = Vec::new();
        for (index, sockets) in per_slot.into_iter().enumerate() {
            let slot = &started.slots[index];
            let reported = if index == 0 {
                Some(Ok(Vec::new()))
            } else {
                slot.shapes.wait_until(deadline).await
            };
            match reported {
                Some(Ok(_)) => slot.sockets.set(Ok(sockets)),
                Some(Err(error)) => return Err(started.abort(error, &finished, count).await),
                None => {
                    // Dropped: closed, out of the reuseport groups.
                    drop(sockets);
                    stuck.push(index);
                }
            }
        }

        // Every slot with its sockets ready.
        for (index, slot) in started.slots.iter().enumerate() {
            if stuck.contains(&index) {
                continue;
            }
            // A slot that has its sockets checks them without waiting: give
            // it a moment even when a stuck slot used up the deadline.
            let checked = deadline.max(rt::now() + Duration::from_secs(5));
            match slot.ready.wait_until(checked).await {
                Some(Ok(())) => {}
                Some(Err(error)) => return Err(started.abort(error, &finished, count).await),
                // coverage: unreachable (a slot checks its sockets without waiting)
                None => {
                    let error = self.stuck(index);
                    return Err(started.abort(error, &finished, count).await);
                }
            }
        }

        let mut threads = Vec::with_capacity(count);
        for (index, slot) in started.slots.into_iter().enumerate() {
            if stuck.contains(&index) {
                let error = self.stuck(index);
                tracing::error!(slot = index, %error, "a slot didn't start: the others serve without it");
                slot.give_up(Err(error));
                // Its thread is left to end on its own.
                continue;
            }
            slot.gate.set(Ok(true));
            threads.extend(slot.thread);
        }
        Ok(PerSlotServer {
            local_addrs,
            stats,
            shutdown,
            threads,
            finished,
        })
    }

    /// The error for slot `index` not ready within the startup timeout.
    fn stuck(&self, index: usize) -> Error {
        Error::Config(format!(
            "slot {index} wasn't ready to serve within {:?} (PerSlot::startup_timeout): its \
             closure or its servers' start never finished",
            self.startup_timeout
        ))
    }
}

/// The slots started so far.
#[derive(Default)]
struct Started {
    slots: Vec<StartedSlot>,
}

struct StartedSlot {
    slot: Slot,
    shapes: Arc<Report<Vec<Shape>>>,
    sockets: Arc<Report<Vec<Sockets>>>,
    ready: Arc<Report<()>>,
    gate: Arc<Report<bool>>,
    end: Arc<SlotEnd>,
    thread: Option<thread::JoinHandle<()>>,
}

impl StartedSlot {
    /// Gives up on the slot: it ends with `result`, never serves, and its
    /// inbox is closed, so a hand-off to it fails at once instead of
    /// waiting for a server that never comes.
    fn give_up(&self, result: Result<(), Error>) {
        self.end.record(result);
        self.sockets.set(Err(Error::Config(
            "the start gave up on this slot".to_owned(),
        )));
        self.gate.set(Ok(false));
        self.slot.slot_group().close_inbox(self.slot.id());
    }
}

impl Started {
    /// Starts `slot`.
    fn spawn<F, S>(
        &mut self,
        slot: Slot,
        factory: &Arc<F>,
        finished: &Arc<Finished>,
        shutdown: &Arc<Shutdown>,
    ) -> Result<(), Error>
    where
        F: Fn(Slot) -> S + Send + Sync + 'static,
        S: IntoIterator<Item = Router>,
    {
        let index = self.slots.len();
        let started = StartedSlot {
            slot: slot.clone(),
            shapes: Arc::default(),
            sockets: Arc::default(),
            ready: Arc::default(),
            gate: Arc::default(),
            end: SlotEnd::new(finished),
            thread: None,
        };
        let start = SlotStart {
            shapes: started.shapes.clone(),
            sockets: started.sockets.clone(),
            ready: started.ready.clone(),
            gate: started.gate.clone(),
            end: started.end.clone(),
            shutdown: shutdown.clone(),
        };
        let factory = factory.clone();
        let cpu = slot.cpu();
        let thread = start_pinned(index, cpu, move |pinned| async move {
            match pinned {
                Ok(()) => run(slot, factory, start).await,
                // coverage: unreachable (os: pinning to a CPU the process may run on fails)
                Err(error) => {
                    start.shapes.set(Err(Error::Io(error)));
                    start.end.record(Ok(()));
                }
            }
        })?;
        self.slots.push(StartedSlot { thread, ..started });
        Ok(())
    }

    /// Stops every slot started so far, before any served, and returns
    /// `error` once they have stopped: their sockets are closed then. A
    /// slot still stuck after a second is not waited for.
    async fn abort(self, error: Error, finished: &Arc<Finished>, count: usize) -> Error {
        let unstarted = count - self.slots.len();
        if unstarted > 0 {
            finished.abandon(unstarted); // coverage: unreachable (os: a slot's thread fails to start)
        }
        for slot in &self.slots {
            // A slot waiting for its sockets, or for the gate, stops now.
            slot.sockets
                .set(Err(Error::Config("the start failed".to_owned())));
            slot.gate.set(Ok(false));
        }
        let stopped = poll_fn(|cx| finished.poll_done(cx));
        if rt::timeout(Duration::from_secs(1), stopped).await.is_err() {
            // A stuck slot: record it, so nothing waits for it.
            for slot in &self.slots {
                slot.give_up(Ok(()));
            }
        }
        error
    }
}

/// Binds each of `shapes`' addresses on `count` slots: the bound address of
/// each server, in order, and each slot's sockets.
fn bind_all(shapes: &[Shape], count: usize) -> Result<(Vec<SocketAddr>, Vec<Vec<Sockets>>), Error> {
    let mut local_addrs = Vec::with_capacity(shapes.len());
    let mut per_slot: Vec<Vec<Sockets>> = (0..count).map(|_| Vec::new()).collect();
    for shape in shapes {
        let addr = shape.addr;
        let bind = |source| Error::Bind { addr, source };
        #[cfg(feature = "http3")]
        if shape.http3 {
            let first = per_slot_http3_first_socket(addr).map_err(bind)?;
            let local = first.local_addr().map_err(Error::Io)?;
            let mut tcp = vec![first];
            for _ in 1..count {
                // coverage: unreachable (os: a bind fails after the first slot's bind succeeded on the same address)
                tcp.push(reuse_port_socket(local).map_err(|source| Error::Bind {
                    addr: local,
                    source,
                })?);
            }
            // coverage: unreachable (os: a UDP bind fails after the first slot's bind succeeded on the same address)
            let udp = crate::transport::http3::reuseport::bind(local, count).map_err(|source| {
                Error::Bind {
                    addr: local,
                    source,
                }
            })?;
            let votes = Arc::new(SteeringVotes::new(
                count,
                udp[0].try_clone().map_err(Error::Io)?,
            ));
            local_addrs.push(local);
            for ((sockets, tcp), udp) in per_slot.iter_mut().zip(tcp).zip(udp) {
                sockets.push(Sockets {
                    requested: addr,
                    tcp,
                    udp: Some((udp, votes.clone())),
                });
            }
            continue;
        }
        let tcp = reuse_port_sockets(addr, count).map_err(bind)?;
        local_addrs.push(tcp[0].local_addr().map_err(Error::Io)?);
        for (sockets, tcp) in per_slot.iter_mut().zip(tcp) {
            sockets.push(Sockets {
                requested: addr,
                tcp,
                udp: None,
            });
        }
    }
    Ok((local_addrs, per_slot))
}
