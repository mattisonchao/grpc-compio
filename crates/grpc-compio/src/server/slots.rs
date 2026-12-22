//! Running servers on slots: [`Slots`] on several and [`Slot`] on one, each
//! a thread with its own compio runtime (a core of the simulated process
//! under compio-sim).
//!
//! Every slot makes its mailbox, if there is one, and its servers, and says
//! which addresses they listen on. The last slot to get there binds them all
//! for every slot. Each slot then registers its servers for hand-offs, and
//! once all have, all accept. The slots share a [`Set`](set::Set) for this,
//! for the stop, and for how they ended.

use std::sync::Arc;

use super::per_slot::{PerSlotStats, SlotPlacement};
use crate::routing::Slot as RoutingSlot;
use crate::rt;
use crate::transport::Error;

mod bind;
mod bridge;
mod context;
mod gate;
mod handle;
mod into;
mod mailbox;
mod names;
mod post;
mod run;
mod set;
mod watching;

pub(super) use self::bind::{Shape, Sockets};
pub use self::bridge::{Bridged, FarSlots, OneOf, SlotBridge};
pub use self::context::SlotContext;
pub(super) use self::gate::Gate;
pub use self::handle::{SlotHandle, SlotsHandle};
pub use self::into::{IntoMailbox, IntoServer};
use self::mailbox::{Mail, MailMaker};
pub use self::mailbox::{MailError, Mailbox, MailboxRef};
use self::run::{ServerMaker, SlotPlan};
use self::set::Set;

/// Which CPUs the slots run on (slot → CPU). Not to be confused with
/// [`Placement`](crate::routing::Placement), which says which slot owns a
/// key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Cpus {
    /// The kernel schedules each slot's thread freely (the default).
    #[default]
    Any,
    /// Each slot on a distinct physical core, spread across NUMA nodes.
    Spread,
    /// Each slot on a distinct physical core, on as few NUMA nodes as
    /// possible.
    Pack,
    /// Slot `i` on CPU `list[i]`.
    List(Vec<usize>),
}

/// Joins a set to a bridge.
type Joins = Box<dyn FnOnce() -> Result<bridge::End, Error>>;

/// A server closure, run once on each slot.
type SharedMaker<M> = Arc<dyn Fn(SlotContext<M>) -> into::Making<super::Router> + Send + Sync>;

/// Servers on several slots, each slot one OS thread with one compio
/// runtime.
///
/// Every slot runs every server: [`add_server`](Self::add_server) once per
/// port. The servers of a slot share its state without locks, and with a
/// [`mailbox`](Self::mailbox) slots can message each other.
///
/// ```no_run
/// # use grpc_compio::server::{NamedService, Server, Service, Slots};
/// # async fn run<S>(public: fn() -> S, internal: fn() -> S) -> Result<(), grpc_compio::transport::Error>
/// # where S: Service + NamedService {
/// let handle = Slots::new("api", 4)
///     .add_server(move |_slot| {
///         Server::builder()
///             .listen("[::]:50051".parse().unwrap())
///             .add_service(public())
///     })
///     .add_server(move |_slot| {
///         Server::builder()
///             .listen("[::]:50052".parse().unwrap())
///             .add_service(internal())
///     })
///     .serve();
/// handle.ready().await?;
/// handle.await
/// # }
/// ```
#[must_use = "slots run nothing until `serve`"]
pub struct Slots<M = ()> {
    name: String,
    count: usize,
    cpus: Cpus,
    mailbox: MailMaker<M>,
    servers: Vec<SharedMaker<M>>,
    /// How to join its bridge, if it was given one.
    joins: Option<Joins>,
}

impl Slots {
    /// `count` slots, named `name-0`, `name-1` and so on: in their threads'
    /// names, log lines and errors. Linux shows 15 bytes of a thread's name,
    /// so there a long `name` is cut short, never the number. Several sets
    /// may share a name.
    ///
    /// Zero slots, and a name that is empty or has a NUL byte, fail when
    /// they are served, with [`Error::Config`].
    pub fn new(name: impl Into<String>, count: usize) -> Self {
        Slots {
            name: name.into(),
            count,
            cpus: Cpus::Any,
            mailbox: mailbox::none(),
            servers: Vec::new(),
            joins: None,
        }
    }

    /// Gives every slot a [`Mailbox`]: `f` runs once on each slot, before
    /// its servers' closures, and returns that slot's. It may be async and
    /// fail: `|slot| async move { Ok(Shards::open(slot.id()).await?) }`.
    ///
    /// The closures of the servers added from now on get a slot with
    /// [`local`](SlotContext::local) and [`mailbox`](SlotContext::mailbox);
    /// those of servers added before don't.
    pub fn mailbox<M, F, T, K>(self, f: F) -> Slots<M>
    where
        M: Mailbox,
        F: Fn(SlotContext) -> T + Send + Sync + 'static,
        T: IntoMailbox<M, K>,
    {
        let f = Arc::new(f);
        let make = move || {
            let f = f.clone();
            Box::new(move |slot| f(slot).into_mailbox()) as mailbox::Maker<M>
        };
        let servers = self.servers.into_iter().map(|make| {
            Arc::new(move |slot: SlotContext<M>| make(slot.without_mailbox())) as SharedMaker<M>
        });
        Slots {
            name: self.name,
            count: self.count,
            cpus: self.cpus,
            mailbox: mailbox::some(make),
            servers: servers.collect(),
            joins: None,
        }
    }
}

impl<M: Bridged> Slots<M> {
    /// Joins the mailboxes to those of another set, over `bridge`: see
    /// [`SlotContext::bridge`]. The last one given counts.
    pub fn slot_bridge<A, B, K>(self, bridge: &SlotBridge<A, B>) -> Self
    where
        A: Bridged<Peer = B>,
        B: Bridged<Peer = A>,
        M: OneOf<A, B, K>,
    {
        let link = bridge.link().clone();
        Slots {
            joins: Some(Box::new(move || link.join::<M>())),
            ..self
        }
    }
}

impl<M: 'static> Slots<M> {
    /// Which CPUs the slots run on; [`Cpus::Any`] by default.
    pub fn cpus(self, cpus: Cpus) -> Self {
        Slots { cpus, ..self }
    }

    /// Adds a server to every slot: `f` runs once on each and returns that
    /// slot's. It may fail (`|slot| Ok(..)`), or be async and fail
    /// (`|slot| async move { Ok(..) }`).
    ///
    /// Each server is one port, which its slots share: with port 0, one
    /// port the system picks. Every slot must listen on the same address.
    pub fn add_server<F, T, K>(mut self, f: F) -> Self
    where
        F: Fn(SlotContext<M>) -> T + Send + Sync + 'static,
        T: IntoServer<K>,
    {
        self.servers
            .push(Arc::new(move |slot| f(slot).into_server()));
        self
    }

    /// Starts the slots, and returns at once with the handle to
    /// [wait for](SlotsHandle::ready) and stop them.
    ///
    /// No server accepts before every slot is ready. The slots are one set:
    /// when one fails (a closure or a server returns an error, or anything
    /// on it panics), all stop, and the handle returns that error.
    pub fn serve(self) -> SlotsHandle<M> {
        let names: Vec<String> = (0..self.count)
            .map(|index| names::slot(&self.name, index))
            .collect();
        let threads = (0..self.count)
            .map(|index| names::thread(&self.name, index))
            .collect();
        let servers = (0..self.count).map(|_| {
            let of_slot = self.servers.iter().map(|make| {
                let make = make.clone();
                Box::new(move |slot| make(slot)) as ServerMaker<M>
            });
            of_slot.collect()
        });
        let (end, joined) = join(self.joins);
        let mail = (self.mailbox)(&names, end);
        start(
            &self.name,
            &self.cpus,
            names,
            threads,
            mail,
            servers.collect(),
            joined,
        )
    }
}

/// Servers on one slot of their own: as [`Slots`], with closures that run
/// once.
#[must_use = "a slot runs nothing until `serve`"]
pub struct Slot<M = ()> {
    name: String,
    cpu: Option<usize>,
    mailbox: MailMaker<M>,
    servers: Vec<ServerMaker<M>>,
    joins: Option<Joins>,
}

impl Slot {
    /// One slot, whose thread is named `name`: as it is, though Linux shows
    /// only its first 15 bytes.
    ///
    /// A name that is empty or has a NUL byte fails when the slot is
    /// served, with [`Error::Config`].
    pub fn new(name: impl Into<String>) -> Self {
        Slot {
            name: name.into(),
            cpu: None,
            mailbox: mailbox::none(),
            servers: Vec::new(),
            joins: None,
        }
    }

    /// Gives the slot a [`Mailbox`]; see [`Slots::mailbox`].
    pub fn mailbox<M, F, T, K>(self, f: F) -> Slot<M>
    where
        M: Mailbox,
        F: FnOnce(SlotContext) -> T + Send + 'static,
        T: IntoMailbox<M, K>,
    {
        let mut f = Some(f);
        let make = move || {
            let f = f.take().expect("one slot has one mailbox");
            Box::new(move |slot| f(slot).into_mailbox()) as mailbox::Maker<M>
        };
        let servers = self.servers.into_iter().map(|make| {
            Box::new(move |slot: SlotContext<M>| make(slot.without_mailbox())) as ServerMaker<M>
        });
        Slot {
            name: self.name,
            cpu: self.cpu,
            mailbox: mailbox::some(make),
            servers: servers.collect(),
            joins: None,
        }
    }
}

impl<M: Bridged> Slot<M> {
    /// Joins the mailbox to those of another set, over `bridge`: see
    /// [`SlotContext::bridge`]. The last one given counts.
    pub fn slot_bridge<A, B, K>(self, bridge: &SlotBridge<A, B>) -> Self
    where
        A: Bridged<Peer = B>,
        B: Bridged<Peer = A>,
        M: OneOf<A, B, K>,
    {
        let link = bridge.link().clone();
        Slot {
            joins: Some(Box::new(move || link.join::<M>())),
            ..self
        }
    }
}

impl<M: 'static> Slot<M> {
    /// Pins the slot to CPU `cpu`.
    pub fn cpu(self, cpu: usize) -> Self {
        Slot {
            cpu: Some(cpu),
            ..self
        }
    }

    /// Adds a server; see [`Slots::add_server`].
    pub fn add_server<F, T, K>(mut self, f: F) -> Self
    where
        F: FnOnce(SlotContext<M>) -> T + Send + 'static,
        T: IntoServer<K>,
    {
        self.servers
            .push(Box::new(move |slot| f(slot).into_server()));
        self
    }

    /// Starts the slot; see [`Slots::serve`].
    pub fn serve(self) -> SlotHandle<M> {
        let cpus = self.cpu.map_or(Cpus::Any, |cpu| Cpus::List(vec![cpu]));
        let names = vec![self.name.clone()];
        let (end, joined) = join(self.joins);
        let mail = (self.mailbox)(&names, end);
        let servers = vec![self.servers];
        start(
            &self.name,
            &cpus,
            names.clone(),
            names,
            mail,
            servers,
            joined,
        )
    }
}

/// Joins the bridge, if there is one: this set's side, and whether that
/// worked.
fn join(joins: Option<Joins>) -> (Option<bridge::End>, Result<(), Error>) {
    match joins.map(|join| join()) {
        None => (None, Ok(())),
        Some(Ok(end)) => (Some(end), Ok(())),
        Some(Err(error)) => (None, Err(error)),
    }
}

/// Starts the set `name`: a slot for each of `names`, on a thread named as
/// `threads` says, with its part of `mail` and `servers`.
#[allow(clippy::too_many_arguments)]
fn start<M: 'static, N>(
    name: &str,
    cpus: &Cpus,
    names: Vec<String>,
    threads: Vec<String>,
    mail: Mail<M>,
    servers: Vec<Vec<ServerMaker<M>>>,
    joined: Result<(), Error>,
) -> SlotsHandle<M, N> {
    let count = names.len();
    let per_slot = servers.first().map_or(0, Vec::len);
    let planned = joined.and_then(|()| names::check(name)).and_then(|()| {
        if count > 0 && per_slot == 0 && mail.boxes.posts.is_none() {
            return Err(Error::Config(format!(
                "the slots {name:?} have nothing to run: give them a server (add_server) or a \
                 mailbox"
            )));
        }
        plan(count, cpus)
    });
    let (slots, stats) = match planned {
        Ok(planned) => planned,
        Err(error) => {
            // `mail.starters` drop: the mailboxes close.
            return SlotsHandle::failed(error, mail.boxes);
        }
    };
    let set = Arc::new(Set::new(names, per_slot));
    let handle = SlotsHandle::new(set.clone(), stats, mail.boxes.clone());
    let parts = slots
        .into_iter()
        .zip(threads)
        .zip(mail.starters)
        .zip(servers);
    for (index, (((slot, thread), mailbox), servers)) in parts.enumerate() {
        let cpu = slot.cpu();
        let end = run::End::new(set.clone(), slot.id());
        let plan = SlotPlan {
            name: Arc::from(set.name(index)),
            slot,
            mailbox,
            servers,
        };
        let started = rt::spawn_slot(index, thread, cpu, move |pinned| {
            run::run(plan, end, pinned)
        });
        if let Err(error) = started {
            // The slots started already stop; the others never start.
            set.not_started(index, error);
            break;
        }
    }
    handle
}

/// The slots, each with its CPU, checked before any thread starts.
fn plan(count: usize, cpus: &Cpus) -> Result<(Vec<RoutingSlot>, PerSlotStats), Error> {
    if count == 0 {
        return Err(Error::Config("Slots needs at least one slot".to_owned()));
    }
    rt::check_slots(count)?;
    let placement = match cpus {
        Cpus::Any => SlotPlacement::Unpinned,
        Cpus::Spread => SlotPlacement::Spread,
        Cpus::Pack => SlotPlacement::Pack,
        Cpus::List(list) => SlotPlacement::Explicit(list.clone()),
    };
    let cpus = super::per_slot::plan(&placement, count)?;
    let slots = super::per_slot::new_slots(&cpus)?;
    let stats = PerSlotStats::new(slots[0].slot_group().clone(), cpus.into());
    Ok((slots, stats))
}
