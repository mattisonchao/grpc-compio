//! Whether an xDS server serves, and with which listener: a sans-IO state
//! machine ([gRFC A36]).
//!
//! The server starts not serving. A listener for its address, once every
//! RDS resource it names has answered (with routes, or that they are
//! missing), becomes the current one: the server serves with it, and the
//! connections of the one before are drained. A listener for another
//! address, or a listener that is gone, stops serving (and drains every
//! connection). A listener the management server got wrong keeps the
//! current one in use; with none, the server stays not serving.
//!
//! [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::rc::Rc;

use super::listener::ServerListener;
use crate::resource::listener::RouteSource;

/// Whether the server serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServingStatus {
    /// It serves with a listener from the management server.
    Serving,
    /// It closes every connection, for this reason.
    NotServing(String),
}

/// What the driver tells the state machine.
#[derive(Debug, Clone)]
pub(crate) enum Event {
    Listener(Rc<ServerListener>),
    /// The listener can't be used: stop using it (gRFC A88).
    ListenerGone(String),
    /// An ambient error: a listener in use stays in use.
    ListenerError(String),
    /// An RDS resource answered: routes, missing or invalid.
    RdsAnswered(String),
}

/// What the driver does.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Action {
    Status(ServingStatus),
    WatchRds(String),
    UnwatchRds(String),
    /// Serve with this listener (`None`: serve nothing), draining the
    /// connections of the one before.
    Publish(Option<Rc<ServerListener>>),
}

fn rds_names(l: &ServerListener) -> BTreeSet<String> {
    l.filter_chains
        .iter()
        .chain(&l.default_filter_chain)
        .filter_map(|c| match &c.http.routes {
            RouteSource::Rds(name) => Some(name.clone()),
            RouteSource::Inline(_) => None,
        })
        .collect()
}

pub(crate) struct ServingState {
    local: SocketAddr,
    current: Option<Rc<ServerListener>>,
    /// A listener waiting for its RDS resources.
    pending: Option<Rc<ServerListener>>,
    /// The RDS resources watched, and those that have answered.
    watched: BTreeSet<String>,
    answered: BTreeSet<String>,
    status: Option<ServingStatus>,
}

impl ServingState {
    /// A server listening on `local`.
    pub(crate) fn new(local: SocketAddr) -> Self {
        ServingState {
            local,
            current: None,
            pending: None,
            watched: BTreeSet::new(),
            answered: BTreeSet::new(),
            status: None,
        }
    }

    pub(crate) fn handle(&mut self, event: Event, out: &mut Vec<Action>) {
        match event {
            Event::Listener(l) => {
                if !self.is_mine(&l) {
                    let why = format!(
                        "listener {:?} is for {}:{}, not {}",
                        l.name, l.address, l.port, self.local
                    );
                    return self.stop(why, out);
                }
                if self.pending.is_none()
                    && let Some(current) = &self.current
                    && **current == *l
                {
                    return;
                }
                self.pending = Some(l);
                self.rewatch(out);
                self.try_activate(out);
            }
            Event::ListenerGone(why) => self.stop(why, out),
            Event::ListenerError(why) => {
                if self.current.is_none() && self.pending.is_none() {
                    self.set_status(ServingStatus::NotServing(why), out);
                }
            }
            Event::RdsAnswered(name) => {
                if self.watched.contains(&name) {
                    self.answered.insert(name);
                    self.try_activate(out);
                }
            }
        }
    }

    fn is_mine(&self, l: &ServerListener) -> bool {
        l.address == self.local.ip() && (l.port == 0 || l.port == u32::from(self.local.port()))
    }

    fn stop(&mut self, why: String, out: &mut Vec<Action>) {
        self.pending = None;
        if self.current.take().is_some() {
            out.push(Action::Publish(None));
        }
        self.rewatch(out);
        self.set_status(ServingStatus::NotServing(why), out);
    }

    /// Watches the RDS resources the current and pending listeners need,
    /// and no others.
    fn rewatch(&mut self, out: &mut Vec<Action>) {
        let needed: BTreeSet<String> = self
            .current
            .iter()
            .chain(&self.pending)
            .flat_map(|l| rds_names(l))
            .collect();
        for gone in self.watched.difference(&needed) {
            out.push(Action::UnwatchRds(gone.clone()));
            self.answered.remove(gone);
        }
        for new in needed.difference(&self.watched) {
            out.push(Action::WatchRds(new.clone()));
        }
        self.watched = needed;
    }

    fn try_activate(&mut self, out: &mut Vec<Action>) {
        let Some(pending) = &self.pending else {
            return;
        };
        if !rds_names(pending).is_subset(&self.answered) {
            return;
        }
        let pending = self.pending.take();
        self.current = pending.clone();
        out.push(Action::Publish(pending));
        self.rewatch(out);
        self.set_status(ServingStatus::Serving, out);
    }

    fn set_status(&mut self, status: ServingStatus, out: &mut Vec<Action>) {
        if self.status.as_ref() != Some(&status) {
            self.status = Some(status.clone());
            out.push(Action::Status(status));
        }
    }
}

#[cfg(test)]
mod tests;
