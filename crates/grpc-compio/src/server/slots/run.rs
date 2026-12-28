//! What a slot's thread runs, from its start to its end: its mailbox, its
//! servers, and their stop.

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use super::Sockets;
use super::context::SlotContext;
use super::gate::Gate;
use super::into::Making;
use super::mailbox::{Running, Starter};
use super::server::{AnyServer, Prepared};
use super::set::{Phase, Set, Stop};
use super::tasks::{Failed, Tasks};
use super::watching::Watching;
use crate::BoxError;
use crate::routing::{Slot as RoutingSlot, SlotId};
use crate::rt;
use crate::server::redirect::InboxHold;
use crate::transport::Error;

/// How long a mailbox gets to finish once a slot failed.
const CLEAN_UP: Duration = Duration::from_secs(5);

/// An `add_server` closure, for one slot.
pub(super) type ServerMaker<M> = Box<dyn FnOnce(SlotContext<M>) -> Making<AnyServer> + Send>;

/// What one slot is to run.
pub(super) struct SlotPlan<M> {
    pub(super) name: Arc<str>,
    /// The name of the set.
    pub(super) set: Arc<str>,
    pub(super) slot: RoutingSlot,
    pub(super) mailbox: Starter<M>,
    pub(super) servers: Vec<ServerMaker<M>>,
}

/// Records that a slot ended, once dropped; and why, if it panicked.
pub(super) struct End {
    set: Arc<Set>,
    slot: SlotId,
    /// The slot's thread runs.
    running: bool,
}

impl End {
    pub(super) fn new(set: Arc<Set>, slot: SlotId) -> Self {
        End {
            set,
            slot,
            running: false,
        }
    }
}

impl Drop for End {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.set
                .fail(self.slot.index(), panicked(&self.set, self.slot));
        }
        self.set.end(self.slot.index(), self.running);
    }
}

fn panicked(set: &Set, slot: SlotId) -> Error {
    Error::Io(io::Error::other(format!(
        "slot {} panicked",
        set.name(slot.index())
    )))
}

/// Runs a slot.
pub(super) async fn run<M: 'static>(plan: SlotPlan<M>, mut end: End, pinned: io::Result<()>) {
    end.running = true;
    let (set, id) = (end.set.clone(), end.slot);
    if let Err(error) = pinned {
        return set.fail(id.index(), Error::Io(error)); // coverage: unreachable (os: pinning to a CPU the process may run on fails)
    }
    // The inbox is the slot's, not its servers': drained until its end.
    let inbox = InboxHold::new(&plan.slot);
    noticing(&set, id.index(), whole(&set, plan)).await;
    drop(inbox);
}

/// `slot`'s work, noting when the slot has seen the set stop: its thread
/// isn't blocked.
async fn noticing(set: &Arc<Set>, slot: usize, work: impl Future<Output = ()>) {
    let mut watching = Watching::new(set.clone());
    let mut noticed = false;
    let mut work = pin!(work);
    poll_fn(|cx| {
        if !noticed && watching.changed(cx) && set.lock().stop.is_some() {
            noticed = true;
            set.change(|state| state.noticed[slot] = true);
        }
        work.as_mut().poll(cx)
    })
    .await;
}

/// A slot's work: mailbox, servers, and the stop in the reverse order.
async fn whole<M: 'static>(set: &Arc<Set>, plan: SlotPlan<M>) {
    let slot = plan.slot.id().index();
    let tasks = Rc::new(Tasks::default());
    // However the slot ends, the tasks spawned on it end with it.
    let cancel = Cancel(tasks.clone());
    let bare = SlotContext::new(plan.slot, plan.name, plan.set, tasks);
    let making = (plan.mailbox)(bare);
    let making = set.warning(slot, making);
    let (context, mut mailbox) = match set.unless_stopped(making).await {
        Some(Ok(made)) => made,
        Some(Err(error)) => return set.fail(slot, into_error(error)),
        None => return,
    };
    let count = plan.servers.len();
    let grace = Cell::new(None);
    let hook = mailbox.as_mut().and_then(|m| m.on_shutdown.take());
    let mut telling: Telling<'_> = hook.map(|hook| Box::pin(tell(set, slot, hook, &grace)) as _);
    let served = {
        let serving = serve(set, &context, plan.servers, &grace);
        beside(set, &context, &mut mailbox, &mut telling, serving).await
    };
    if let Err(error) = served {
        set.fail(slot, error);
    }
    set.change(|state| state.phases[slot] = Phase::Stopped);
    // Calls still running on other slots may message this one: its mailbox
    // goes on until every slot's servers have stopped. Without servers, it
    // is all there is: until the set stops.
    let stopped = set.until(|state| match state.stop {
        Some(Stop::Failed) => Some(()),
        Some(Stop::Graceful(_)) => (state.all_told() && state.stopped()).then_some(()),
        None => (count > 0 && state.stopped()).then_some(()),
    });
    let stopped = async {
        stopped.await;
        Ok(())
    };
    if let Err(error) = beside(set, &context, &mut mailbox, &mut telling, stopped).await {
        set.fail(slot, error);
    }
    // Before the mailbox's stop: nothing watches the tasks after this.
    drop(cancel);
    if let Some(mailbox) = mailbox {
        finish(set, slot, mailbox).await;
    }
}

/// [`tell`], until it is done.
type Telling<'a> = Option<Pin<Box<dyn Future<Output = Result<(), Error>> + 'a>>>;

/// Runs slot `slot`'s `on_shutdown` once a graceful shutdown starts, if the
/// servers accept by then; for as long as the shutdown's grace or the slot's
/// first server's, `own`, or until a slot fails. Fails if it panics.
async fn tell(
    set: &Arc<Set>,
    slot: usize,
    on_shutdown: Pin<Box<dyn Future<Output = ()>>>,
    own: &Cell<Option<Duration>>,
) -> Result<(), Error> {
    let asked = set.until(|state| match state.stop {
        Some(Stop::Graceful(grace)) if state.open => Some(grace),
        _ => None,
    });
    let grace = asked.await.or(own.get());
    // A task of its own: the slot's mailbox and servers go on beside it.
    let mut running = rt::spawn(on_shutdown);
    let limit = async {
        match grace {
            Some(grace) => rt::sleep(grace).await,
            None => std::future::pending().await,
        }
    };
    let failed = set.until(|state| (state.stop == Some(Stop::Failed)).then_some(()));
    let (mut limit, mut failed) = (pin!(limit), pin!(failed));
    let ended = poll_fn(|cx| {
        if let Poll::Ready(ended) = Pin::new(&mut running).poll(cx) {
            return Poll::Ready(Some(ended));
        }
        if limit.as_mut().poll(cx).is_ready() {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            tracing::warn!(
                slot = set.name(slot),
                "on_shutdown didn't return within the grace: dropped"
            );
            return Poll::Ready(None);
        }
        failed.as_mut().poll(cx).map(|()| None)
    });
    if let Some(Err(_)) = ended.await {
        return Err(panicked(set, SlotId::new(slot as u32)));
    }
    set.change(|state| state.told[slot] = true);
    Ok(())
}

/// Cancels a slot's tasks once dropped.
struct Cancel(Rc<Tasks>);

impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// `work`, unless the slot's mailbox panics first, in a message or in
/// `on_shutdown`, or one of its tasks fails.
async fn beside<M>(
    set: &Set,
    context: &SlotContext<M>,
    mailbox: &mut Option<Running>,
    telling: &mut Telling<'_>,
    work: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error> {
    let mut work = pin!(work);
    let ended = poll_fn(|cx| {
        if poll_ended(mailbox, cx).is_ready() {
            // It ends by itself only once closed.
            return Poll::Ready(Err(panicked(set, context.id())));
        }
        // A task's panic ends the slot where it is, as a server's does; its
        // error stops the set, the calls with their grace, as a server's.
        while let Poll::Ready(failed) = context.tasks().poll_failed(cx) {
            match failed {
                Failed::Panicked => return Poll::Ready(Err(panicked(set, context.id()))),
                Failed::Error(error) => set.fail(context.id().index(), into_error(error)),
            }
        }
        if let Some(tell) = telling
            && let Poll::Ready(told) = tell.as_mut().poll(cx)
        {
            *telling = None;
            if told.is_err() {
                return Poll::Ready(told);
            }
        }
        work.as_mut().poll(cx)
    });
    ended.await
}

/// Ready once the mailbox's task ended; it has none after that.
fn poll_ended(
    mailbox: &mut Option<Running>,
    cx: &mut Context<'_>,
) -> Poll<Result<(), rt::JoinError>> {
    let Some(running) = mailbox else {
        return Poll::Pending;
    };
    let ended = Pin::new(&mut running.task).poll(cx);
    if ended.is_ready() {
        *mailbox = None;
    }
    ended
}

/// Stops the mailbox: it handles the messages it has (not if a slot failed),
/// then runs its `stop`. It takes as long as it needs, or the shutdown's
/// grace, or [`CLEAN_UP`] once a slot failed.
async fn finish(set: &Arc<Set>, slot: usize, mailbox: Running) {
    let failed = set.lock().stop == Some(Stop::Failed);
    mailbox.close(failed);
    let mut watching = Watching::new(set.clone());
    let mut limit = None;
    let mut timer = None;
    let mut mailbox = Some(mailbox);
    let ended = poll_fn(|cx| {
        if let Poll::Ready(ended) = poll_ended(&mut mailbox, cx) {
            return Poll::Ready(Some(ended));
        }
        if watching.changed(cx) {
            let wanted = match set.lock().stop {
                Some(Stop::Failed) => Some(CLEAN_UP),
                Some(Stop::Graceful(grace)) => grace,
                None => None,
            };
            if wanted != limit {
                limit = wanted;
                timer = wanted.map(|limit| Box::pin(rt::sleep(limit)));
            }
        }
        match &mut timer {
            Some(timer) => timer.as_mut().poll(cx).map(|()| None),
            None => Poll::Pending,
        }
    });
    match ended.await {
        Some(Ok(())) => {}
        Some(Err(_)) => set.fail(slot, panicked(set, SlotId::new(slot as u32))),
        // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
        None => tracing::warn!(
            slot = set.name(slot),
            "the mailbox didn't stop in time: dropped"
        ),
    }
}

/// Makes the slot's servers and serves them until each has stopped, or the
/// first error.
async fn serve<M: 'static>(
    set: &Arc<Set>,
    context: &SlotContext<M>,
    makers: Vec<ServerMaker<M>>,
    grace: &Cell<Option<Duration>>,
) -> Result<(), Error> {
    let slot = context.id().index();
    let making = async {
        let mut servers = Vec::with_capacity(makers.len());
        for (index, make) in makers.into_iter().enumerate() {
            let server = make(context.clone()).await.map_err(into_error)?;
            servers.push(server.0.prepare(context.routing(), index)?);
        }
        Ok::<Vec<Box<dyn Prepared>>, Error>(servers)
    };
    let Some(servers) = set.unless_stopped(set.warning(slot, making)).await else {
        return Ok(());
    };
    let servers = servers?;
    grace.set(servers.first().and_then(|first| first.shutdown_grace()));
    let shapes = servers.iter().map(|server| server.shape()).collect();
    let Some(sockets) = set.sockets(slot, shapes).await? else {
        return Ok(());
    };
    let tasks = servers
        .into_iter()
        .zip(sockets)
        .enumerate()
        .map(|(index, (server, sockets))| {
            let task = rt::spawn(serve_one(set, slot, index, server, sockets));
            (index, task)
        })
        .collect();
    all(set, context.id(), tasks).await
}

fn serve_one(
    set: &Arc<Set>,
    slot: usize,
    index: usize,
    server: Box<dyn Prepared>,
    sockets: Option<Sockets>,
) -> impl Future<Output = Result<(), Error>> + use<> {
    let signal = set.clone().stopping(index, server.shutdown_grace());
    server.serve(sockets, Box::pin(signal), Gate::new(set, slot))
}

/// Waits for every server of slot `id` to stop. The first error stops the
/// set, and so the others; a panic ends the slot where it is, since its
/// state may be half updated.
async fn all(
    set: &Set,
    id: SlotId,
    mut tasks: Vec<(usize, rt::JoinHandle<Result<(), Error>>)>,
) -> Result<(), Error> {
    poll_fn(|cx| {
        let mut at = 0;
        while at < tasks.len() {
            match Pin::new(&mut tasks[at].1).poll(cx) {
                Poll::Pending => at += 1,
                Poll::Ready(ended) => {
                    let (server, _) = tasks.swap_remove(at);
                    match ended {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => set.fail(id.index(), error),
                        Err(_) => return Poll::Ready(Err(panicked(set, id))),
                    }
                    set.server_done(id.index(), server);
                }
            }
        }
        if tasks.is_empty() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    })
    .await
}

/// A closure's error as the handle returns it: a transport error as it is,
/// any other as [`Error::Io`]'s source.
fn into_error(error: BoxError) -> Error {
    match error.downcast::<Error>() {
        Ok(error) => *error,
        Err(error) => Error::Io(io::Error::other(error)),
    }
}
