use grpc_compio::client::__internal::{CallEnd, fixed_picker};
use grpc_compio::client::lb::SubchannelState;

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

fn picker(entries: Vec<Entry>, child: Rc<dyn EndpointPicker>, mode: ChildPolicy) -> GrpclbPicker {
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
