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

use crate::routing::Slot as RoutingSlot;
use crate::rt;
use crate::transport::Error;

mod bind;
mod bridge;
mod context;
mod cpus;
mod gate;
mod handle;
mod into;
mod mailbox;
mod names;
mod observe;
mod post;
mod run;
mod server;
mod set;
mod sockets;
mod stats;
mod tasks;
#[cfg(feature = "http3")]
mod votes;
mod watching;

pub(super) use self::bind::{Shape, Sockets};
pub use self::bridge::{Bridged, FarSlots, OneOf, SlotBridge};
pub use self::context::SlotContext;
pub use self::cpus::Cpus;
pub(super) use self::gate::Gate;
pub use self::handle::{SlotHandle, SlotsHandle};
pub use self::into::{IntoMailbox, IntoServer};
use self::mailbox::{Mail, MailMaker};
pub use self::mailbox::{MailError, MailErrorKind, Mailbox, MailboxRef};
pub use self::observe::SlotsObserver;
use self::run::{ServerMaker, SlotPlan};
pub(super) use self::server::{Prepared, Serving, Signal, SlotServer};
use self::set::Set;
pub use self::stats::{SlotStats, SlotsStats};

/// Joins a set to a bridge.
type Joins = Box<dyn FnOnce() -> Result<bridge::End, Error>>;

/// The observers of a set, told in order when it starts.
type Observers = Vec<Box<dyn SlotsObserver>>;

/// A server closure, run once on each slot.
type SharedMaker<M> = Arc<dyn Fn(SlotContext<M>) -> into::Making<server::AnyServer> + Send + Sync>;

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
    observers: Observers,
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
            observers: Vec::new(),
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
            observers: self.observers,
        }
    }
}

impl<M: Bridged> Slots<M> {
    /// Joins the mailboxes to those of another set, over `bridge`: see
    /// [`SlotContext::bridge`]. The last one given counts.
    pub fn bridge<A, B, K>(self, bridge: &SlotBridge<A, B>) -> Self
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

    /// Adds an observer, told when the slots start: see [`SlotsObserver`].
    /// Several may be added, told in order.
    pub fn observer(mut self, observer: impl SlotsObserver) -> Self {
        self.observers.push(Box::new(observer));
        self
    }

    /// Adds a server to every slot: `f` runs once on each and returns that
    /// slot's. It may fail (`|slot| Ok(..)`), or be async and fail
    /// (`|slot| async move { Ok(..) }`). One that only ever fails names the
    /// server it would return: `Err::<Router, _>("no shard map")`.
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
    ///
    /// They stop at once then, not in turn. The calls in flight get their
    /// server's [`shutdown_grace`](super::Server::shutdown_grace), or 10
    /// seconds if it has none, and each mailbox 5 seconds to stop. A slot
    /// whose thread is blocked isn't waited for past 5 seconds: the handle
    /// returns, and the thread is left behind.
    pub fn serve(self) -> SlotsHandle<M> {
        let names: Vec<String> = (0..self.count)
            .map(|index| names::slot(&self.name, index))
            .collect();
        let threads = (0..self.count).map(|index| names::thread(&self.name, index));
        let servers = (0..self.count).map(|_| {
            let of_slot = self.servers.iter().map(|make| {
                let make = make.clone();
                Box::new(move |slot| make(slot)) as ServerMaker<M>
            });
            of_slot.collect()
        });
        let (end, planned) = plan(&self.name, self.count, &self.cpus, self.joins);
        let mail = (self.mailbox)(&names, end);
        let slots = names.into_iter().zip(threads).collect();
        start(
            &self.name,
            planned,
            slots,
            mail,
            servers.collect(),
            self.observers,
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
    observers: Observers,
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
            observers: Vec::new(),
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
            observers: self.observers,
        }
    }
}

impl<M: Bridged> Slot<M> {
    /// Joins the mailbox to those of another set, over `bridge`: see
    /// [`SlotContext::bridge`]. The last one given counts.
    pub fn bridge<A, B, K>(self, bridge: &SlotBridge<A, B>) -> Self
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

    /// Adds an observer, told when the slot starts; see
    /// [`Slots::observer`].
    pub fn observer(mut self, observer: impl SlotsObserver) -> Self {
        self.observers.push(Box::new(observer));
        self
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
        let (end, planned) = plan(&self.name, 1, &cpus, self.joins);
        let mail = (self.mailbox)(std::slice::from_ref(&self.name), end);
        let slots = vec![(self.name.clone(), self.name.clone())];
        start(
            &self.name,
            planned,
            slots,
            mail,
            vec![self.servers],
            self.observers,
        )
    }
}

/// Starts the set `name`: a slot for each of `slots` (its name, and its
/// thread's), with its part of `mail` and `servers`; or fails, as `planned`
/// did.
fn start<M: 'static, N>(
    name: &str,
    planned: Result<Plan, Error>,
    slots: Vec<(String, String)>,
    mail: Mail<M>,
    servers: Vec<Vec<ServerMaker<M>>>,
    observers: Observers,
) -> SlotsHandle<M, N> {
    let (names, threads): (Vec<String>, Vec<String>) = slots.into_iter().unzip();
    let per_slot = servers.first().map_or(0, Vec::len);
    let planned = planned.and_then(|plan| {
        if per_slot == 0 && mail.boxes.posts.is_none() {
            return Err(Error::Config(format!(
                "the slots {name:?} have nothing to run: give them a server (add_server) or a \
                 mailbox"
            )));
        }
        Ok(plan)
    });
    let (slots, stats) = match planned {
        Ok(planned) => planned,
        Err(error) => {
            // `mail.starters` drop: the mailboxes close.
            return SlotsHandle::failed(name, error, mail.boxes);
        }
    };
    for observer in &observers {
        observer.on_start(stats.clone());
    }
    let set = Arc::new(Set::new(names, per_slot, &mail.boxes));
    let handle = SlotsHandle::new(set.clone(), stats, mail.boxes.clone());
    let set_name: Arc<str> = Arc::from(name);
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
            set: set_name.clone(),
            slot,
            mailbox,
            servers,
        };
        let started = rt::spawn_slot(index, thread, cpu, move |pinned| {
            run::run(plan, end, pinned)
        });
        // coverage: unreachable (os: a thread fails to start)
        if let Err(error) = started {
            // The slots started already stop; the others never start.
            set.not_started(index, error);
            break;
        }
    }
    handle
}

/// The slots, each with its CPU, and their counts.
type Plan = (Vec<RoutingSlot>, SlotsStats);

/// Checks the set `name` of `count` slots before any thread starts, then
/// joins its bridge, if it has one: its side, so a set that can't start
/// takes none.
fn plan(
    name: &str,
    count: usize,
    cpus: &Cpus,
    joins: Option<Joins>,
) -> (Option<bridge::End>, Result<Plan, Error>) {
    let planned = names::check(name).and_then(|()| plan_slots(name, count, cpus));
    match (planned, joins) {
        (Ok(plan), Some(join)) => match join() {
            Ok(end) => (Some(end), Ok(plan)),
            Err(error) => (None, Err(error)),
        },
        (planned, _) => (None, planned),
    }
}

fn plan_slots(name: &str, count: usize, cpus: &Cpus) -> Result<Plan, Error> {
    if count == 0 {
        return Err(Error::Config("Slots needs at least one slot".to_owned()));
    }
    rt::check_slots(count)?;
    let cpus = cpus::plan(cpus, count)?;
    let slots = RoutingSlot::set(&cpus);
    let stats = SlotsStats::new(name, &slots);
    Ok((slots, stats))
}
