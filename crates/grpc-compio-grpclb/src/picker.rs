//! The picker of a server list: drop entries fail calls in turn; other
//! calls go to the backends with their entry's `lb-token`, counted in the
//! client's load report.

use std::cell::Cell;
use std::collections::HashMap;
use std::rc::Rc;

use grpc_compio::Status;
use grpc_compio::client::lb::{EndpointId, EndpointPicker, PickArgs, PickResult, Picked};
use grpc_compio::metadata::{Ascii, MetadataMap, MetadataValue};

use crate::config::ChildPolicy;
use crate::stats::Stats;

/// The metadata key of a backend's load balance token.
pub const LB_TOKEN_HEADER: &str = "lb-token";

/// One entry of the balancer's server list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Entry {
    /// Calls this entry's turn falls on are dropped, and counted under
    /// its token.
    Drop(Rc<str>),
    /// A backend, with the token its calls carry.
    Backend {
        endpoint: EndpointId,
        token: Rc<str>,
    },
}

/// A server list, as the pickers made from it share it: where the turn of
/// the drop entries and of the backends is.
#[derive(Debug, Default)]
pub(crate) struct ServerList {
    entries: Vec<Entry>,
    next_drop: Cell<usize>,
    next_backend: Cell<usize>,
}

impl ServerList {
    pub(crate) fn new(entries: Vec<Entry>) -> Self {
        ServerList {
            entries,
            ..Self::default()
        }
    }

    /// The token of the drop entry whose turn it is, if the turn falls on
    /// one. Every call moves the turn on, as gRPC C++ walks the list.
    fn should_drop(&self) -> Option<&Rc<str>> {
        if self.entries.is_empty() {
            return None;
        }
        let i = self.next_drop.get();
        self.next_drop.set((i + 1) % self.entries.len());
        match &self.entries[i] {
            Entry::Drop(token) => Some(token),
            Entry::Backend { .. } => None,
        }
    }

    /// The next backend entry, in list order, whose endpoint `ready` takes.
    /// A backend listed twice takes twice the calls.
    fn next_ready(&self, ready: impl Fn(EndpointId) -> bool) -> Option<(EndpointId, &Rc<str>)> {
        let n = self.entries.len();
        let start = self.next_backend.get();
        (0..n)
            .map(|k| (start + k) % n)
            .find_map(|i| match &self.entries[i] {
                Entry::Backend { endpoint, token } if ready(*endpoint) => {
                    self.next_backend.set((i + 1) % n);
                    Some((*endpoint, token))
                }
                _ => None,
            })
    }

    /// The token of the first backend entry of `endpoint`.
    fn token_of(&self, endpoint: EndpointId) -> Option<&Rc<str>> {
        self.entries.iter().find_map(|e| match e {
            Entry::Backend {
                endpoint: id,
                token,
            } if *id == endpoint => Some(token),
            _ => None,
        })
    }

    /// The endpoints of its backend entries, once each, in list order.
    pub(crate) fn backends(&self) -> Vec<EndpointId> {
        let mut seen = std::collections::HashSet::new();
        self.entries
            .iter()
            .filter_map(|e| match e {
                Entry::Backend { endpoint, .. } if seen.insert(*endpoint) => Some(*endpoint),
                _ => None,
            })
            .collect()
    }
}

/// Picks with a server list over the child policy's picker.
pub(crate) struct GrpclbPicker {
    pub(crate) list: Rc<ServerList>,
    pub(crate) child: Rc<dyn EndpointPicker>,
    pub(crate) mode: ChildPolicy,
    pub(crate) stats: Rc<Stats>,
}

impl GrpclbPicker {
    fn backend(&self, call: &PickArgs<'_>) -> PickResult {
        if self.mode == ChildPolicy::RoundRobin
            && let Some(ready) = self.child.ready()
        {
            let ready: HashMap<EndpointId, ()> = ready.iter().map(|id| (*id, ())).collect();
            if let Some((endpoint, token)) = self.list.next_ready(|id| ready.contains_key(&id)) {
                return PickResult::Ready(with_token(Picked::new(endpoint), token));
            }
        }
        match self.child.pick(call) {
            PickResult::Ready(picked) => match self.list.token_of(picked.endpoint) {
                Some(token) => PickResult::Ready(with_token(picked, token)),
                None => PickResult::Ready(picked),
            },
            other => other,
        }
    }
}

impl EndpointPicker for GrpclbPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        if let Some(token) = self.list.should_drop() {
            self.stats.drop_call(token);
            return PickResult::Drop(Status::unavailable("drop directed by grpclb balancer"));
        }
        match self.backend(call) {
            PickResult::Ready(mut picked) => {
                self.stats.start(&mut picked.tracker);
                PickResult::Ready(picked)
            }
            other => other,
        }
    }
}

/// `picked`, with `token` in its call's metadata unless it is empty.
fn with_token(picked: Picked, token: &str) -> Picked {
    if token.is_empty() {
        return picked;
    }
    let Ok(value) = token.parse::<MetadataValue<Ascii>>() else {
        return picked;
    };
    let mut metadata = picked.metadata().cloned().unwrap_or_else(MetadataMap::new);
    metadata.insert(LB_TOKEN_HEADER, value);
    picked.with_metadata(metadata)
}

#[cfg(test)]
mod tests {
    use grpc_compio::client::lb::{CallEnd, SubchannelState, fixed_picker};

    use super::*;

    /// A child picker with `ready` endpoints that picks the first.
    struct Child(Vec<EndpointId>);

    impl EndpointPicker for Child {
        fn pick(&self, _: &PickArgs<'_>) -> PickResult {
            match self.0.first() {
                Some(id) => PickResult::Ready(Picked::new(*id)),
                None => PickResult::Queue,
            }
        }

        fn ready(&self) -> Option<&[EndpointId]> {
            Some(&self.0)
        }
    }

    fn backend(endpoint: EndpointId, token: &str) -> Entry {
        Entry::Backend {
            endpoint,
            token: token.into(),
        }
    }

    fn picker(
        entries: Vec<Entry>,
        child: Rc<dyn EndpointPicker>,
        mode: ChildPolicy,
    ) -> GrpclbPicker {
        GrpclbPicker {
            list: Rc::new(ServerList::new(entries)),
            child,
            mode,
            stats: Rc::new(Stats::default()),
        }
    }

    /// What each of `n` picks did: `"<endpoint> <token>"`, `drop` or `queue`.
    fn picks(p: &GrpclbPicker, n: usize) -> Vec<String> {
        let (metadata, extensions) = (MetadataMap::new(), http::Extensions::new());
        let args = PickArgs::new("/s/m", &metadata, &extensions);
        (0..n)
            .map(|_| match p.pick(&args) {
                PickResult::Ready(picked) => {
                    let token = picked
                        .metadata()
                        .and_then(|m| m.get(LB_TOKEN_HEADER))
                        .map(|v| v.to_str().unwrap().to_owned())
                        .unwrap_or_default();
                    picked.tracker.finish_with(CallEnd::sent(true, true));
                    format!("{} {token}", picked.endpoint).trim().to_owned()
                }
                PickResult::Drop(status) => {
                    assert_eq!(status.message(), "drop directed by grpclb balancer");
                    "drop".to_owned()
                }
                PickResult::Queue => "queue".to_owned(),
                other => format!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn round_robin_follows_the_list_with_drops_in_turn() {
        let p = picker(
            vec![
                backend(1, "t1"),
                Entry::Drop("d".into()),
                backend(2, "t2"),
                backend(1, "t1b"),
            ],
            Rc::new(Child(vec![1, 2])),
            ChildPolicy::RoundRobin,
        );
        // The drop turn walks every entry; backends take the other calls in
        // list order, a backend listed twice twice.
        assert_eq!(
            picks(&p, 8),
            [
                "1 t1", "drop", "2 t2", "1 t1b", "1 t1", "drop", "2 t2", "1 t1b"
            ]
        );
        let report = p.stats.take();
        assert_eq!(report.num_calls_started, 8);
        assert_eq!(report.num_calls_finished, 8);
        assert_eq!(report.num_calls_finished_known_received, 6);
        assert_eq!(report.calls_finished_with_drop[0].num_calls, 2);
    }

    #[test]
    fn round_robin_skips_backends_that_are_not_ready() {
        let p = picker(
            vec![backend(1, "t1"), backend(2, "t2"), backend(3, "")],
            Rc::new(Child(vec![3, 2])),
            ChildPolicy::RoundRobin,
        );
        assert_eq!(picks(&p, 4), ["2 t2", "3", "2 t2", "3"]);
    }

    #[test]
    fn without_ready_backends_the_child_decides() {
        let p = picker(
            vec![backend(1, "t1")],
            Rc::new(Child(vec![])),
            ChildPolicy::RoundRobin,
        );
        assert_eq!(picks(&p, 1), ["queue"]);
        let connecting = fixed_picker(&SubchannelState::Connecting);
        let p = picker(vec![backend(1, "t1")], connecting, ChildPolicy::RoundRobin);
        assert_eq!(picks(&p, 1), ["queue"]);
        assert_eq!(p.stats.take().num_calls_started, 0);
    }

    #[test]
    fn pick_first_takes_the_child_pick_with_its_token() {
        let p = picker(
            vec![Entry::Drop("d".into()), backend(2, "t2"), backend(7, "t7")],
            Rc::new(Child(vec![7])),
            ChildPolicy::PickFirst,
        );
        assert_eq!(picks(&p, 3), ["drop", "7 t7", "7 t7"]);
        // An endpoint the list doesn't name (fallback's) gets no token.
        let p = picker(vec![], Rc::new(Child(vec![4])), ChildPolicy::PickFirst);
        assert_eq!(picks(&p, 2), ["4", "4"]);
    }

    #[test]
    fn tokens_that_are_not_ascii_metadata_are_left_out() {
        let p = picker(
            vec![backend(1, "bad\ntoken")],
            Rc::new(Child(vec![1])),
            ChildPolicy::RoundRobin,
        );
        assert_eq!(picks(&p, 1), ["1"]);
    }

    #[test]
    fn backends_are_listed_once_in_order() {
        let list = ServerList::new(vec![
            backend(2, "a"),
            Entry::Drop("d".into()),
            backend(1, "b"),
            backend(2, "c"),
        ]);
        assert_eq!(list.backends(), [2, 1]);
        assert_eq!(list.token_of(2).map(|t| &**t), Some("a"));
        assert_eq!(list.token_of(9), None);
    }
}
