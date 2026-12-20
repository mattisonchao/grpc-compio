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
mod tests {
    use super::*;
    use crate::resource::DecodeContext;
    use crate::resource::listener::tests::router;
    use crate::server::listener::tests::{
        chain, hcm_inline, hcm_rds, route_config, serve_prefix, server_listener,
    };

    const LOCAL: &str = "0.0.0.0:443";

    fn listener(port: u32, rds: &[&str]) -> Rc<ServerListener> {
        let mut chains = Vec::new();
        for (i, name) in rds.iter().enumerate() {
            let matcher = Some(crate::pb::envoy::config::listener::v3::FilterChainMatch {
                source_ports: vec![i as u32 + 1],
                ..Default::default()
            });
            chains.push(chain(name, matcher, &hcm_rds(name, vec![router()])));
        }
        let default = chain(
            "default",
            None,
            &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
        );
        let pb = server_listener("l", "0.0.0.0", port, chains, Some(default));
        Rc::new(super::super::listener::validate(pb, &DecodeContext::default()).unwrap())
    }

    fn run(s: &mut ServingState, event: Event) -> Vec<Action> {
        let mut out = Vec::new();
        s.handle(event, &mut out);
        out
    }

    fn not_serving(why: &str) -> Action {
        Action::Status(ServingStatus::NotServing(why.into()))
    }

    #[test]
    fn a_listener_without_rds_serves_at_once() {
        let mut s = ServingState::new(LOCAL.parse().unwrap());
        let l = listener(443, &[]);
        assert_eq!(
            run(&mut s, Event::Listener(l.clone())),
            [
                Action::Publish(Some(l.clone())),
                Action::Status(ServingStatus::Serving)
            ]
        );
        // The same listener again changes nothing.
        assert_eq!(run(&mut s, Event::Listener(Rc::new((*l).clone()))), []);
    }

    #[test]
    fn port_zero_matches_any_port() {
        let mut s = ServingState::new(LOCAL.parse().unwrap());
        let out = run(&mut s, Event::Listener(listener(0, &[])));
        assert_eq!(out.last(), Some(&Action::Status(ServingStatus::Serving)));
    }

    #[test]
    fn a_listener_waits_for_its_routes() {
        let mut s = ServingState::new(LOCAL.parse().unwrap());
        let l = listener(443, &["a", "b"]);
        assert_eq!(
            run(&mut s, Event::Listener(l.clone())),
            [Action::WatchRds("a".into()), Action::WatchRds("b".into())]
        );
        assert_eq!(run(&mut s, Event::RdsAnswered("a".into())), []);
        assert_eq!(run(&mut s, Event::RdsAnswered("other".into())), []);
        assert_eq!(
            run(&mut s, Event::RdsAnswered("b".into())),
            [
                Action::Publish(Some(l)),
                Action::Status(ServingStatus::Serving)
            ]
        );
    }

    #[test]
    fn an_update_keeps_serving_the_old_listener_until_its_routes_answer() {
        let mut s = ServingState::new(LOCAL.parse().unwrap());
        run(&mut s, Event::Listener(listener(443, &["a"])));
        run(&mut s, Event::RdsAnswered("a".into()));
        let next = listener(443, &["b"]);
        assert_eq!(
            run(&mut s, Event::Listener(next.clone())),
            [Action::WatchRds("b".into())]
        );
        assert_eq!(
            run(&mut s, Event::RdsAnswered("b".into())),
            [Action::Publish(Some(next)), Action::UnwatchRds("a".into())]
        );
    }

    #[test]
    fn another_address_or_a_missing_listener_stops_serving() {
        let mut s = ServingState::new(LOCAL.parse().unwrap());
        let out = run(&mut s, Event::Listener(listener(80, &[])));
        assert!(
            matches!(&out[..], [Action::Status(ServingStatus::NotServing(why))] if why.contains("not 0.0.0.0:443"))
        );
        run(&mut s, Event::Listener(listener(443, &["a"])));
        run(&mut s, Event::RdsAnswered("a".into()));
        assert_eq!(
            run(
                &mut s,
                Event::ListenerGone("the listener does not exist".into())
            ),
            [
                Action::Publish(None),
                Action::UnwatchRds("a".into()),
                not_serving("the listener does not exist")
            ]
        );
        // Back again.
        let l = listener(443, &[]);
        assert_eq!(
            run(&mut s, Event::Listener(l.clone())),
            [
                Action::Publish(Some(l)),
                Action::Status(ServingStatus::Serving)
            ]
        );
    }

    #[test]
    fn errors_keep_the_listener_in_use() {
        let mut s = ServingState::new(LOCAL.parse().unwrap());
        assert_eq!(
            run(&mut s, Event::ListenerError("bad".into())),
            [not_serving("bad")]
        );
        assert_eq!(run(&mut s, Event::ListenerError("bad".into())), []);
        run(&mut s, Event::Listener(listener(443, &[])));
        assert_eq!(run(&mut s, Event::ListenerError("worse".into())), []);
    }
}
